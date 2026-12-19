#!/usr/bin/env python3
"""Disposable single-node K3s integration test of an external checkpoint protocol.

Never point this fixture at a production cluster. It requires the ephemeral
GitHub Actions K3s runner, retains PVCs by default, and authorizes individual
deletions only through the test coordinator identity.
"""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("checkpoint_helpers", HERE / "verify-frozen-checkpoint.py")
core = importlib.util.module_from_spec(spec)
spec.loader.exec_module(core)
sql, rows, status = core.sql, core.rows, core.status
logical_state, locked = core.logical_state, core.locked
wait_for = core.wait_for

RUN = os.environ.get("GITHUB_RUN_ID", "")
ATTEMPT = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
if not RUN.isdigit() or not ATTEMPT.isdigit() or os.environ.get("CHECKPOINT_DISPOSABLE_K3S") != "1":
    raise SystemExit("This fixture may run only in its disposable K3s CI job")
NS = f"streams-checkpoint-{RUN}-{ATTEMPT}"
STS = "manticore"
PODS = [f"{STS}-{i}" for i in range(3)]
CLAIMS = [f"data-{name}" for name in PODS]
LOCK = "streams.test/checkpoint-epoch"
APPROVAL = "streams.test/approved-uid"
APPROVAL_EPOCH = "streams.test/approved-epoch"
SA = {name: f"system:serviceaccount:{NS}:{name}" for name in ("cleanup", "scaler")}
IMAGE = "docker.io/library/test-kit-light:img"
POLICIES = [f"{NS}-sts", f"{NS}-pvc"]
STORAGE_ROOT = Path("/var/lib/rancher/k3s/storage").resolve()
EVIDENCE = []
CREATED_NAMESPACE = False


class SafetyError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise SafetyError(message)


def k(*args, actor=None, data=None, check=True, namespace=True, timeout=240):
    command = ["kubectl"]
    if namespace:
        command += ["-n", NS]
    if actor:
        command += ["--as", SA[actor]]
    command += list(args)
    p = subprocess.run(command, input=data, text=True, capture_output=True, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"{command}: {p.stderr.strip()} {p.stdout.strip()}")
    return p


def obj(kind, name):
    raw = k("get", kind, name, "-o", "json", "--ignore-not-found").stdout.strip()
    return json.loads(raw) if raw else None


def apply(resource):
    k("apply", "-f", "-", data=json.dumps(resource))


def deny(result, reason):
    require(result.returncode != 0 and reason in result.stderr,
            f"Expected denial {reason!r}, got {result.returncode}: {result.stderr} {result.stdout}")


def passed(message):
    EVIDENCE.append(message)
    print("PASS:", message, flush=True)


def meta(resource, key):
    return resource["metadata"][key]


def sts():
    result = obj("sts", STS)
    require(result is not None, "Missing StatefulSet")
    return result


def patch_sts(patch, actor="cleanup"):
    return k("patch", "sts", STS, "--type=json", "-p", json.dumps(patch), actor=actor)


def epoch_patch(value, snapshot):
    return [
        {"op": "test", "path": "/metadata/resourceVersion", "value": meta(snapshot, "resourceVersion")},
        {"op": "add", "path": "/metadata/annotations/streams.test~1checkpoint-epoch", "value": value},
    ]


def lock_epoch():
    return sts()["metadata"].get("annotations", {}).get(LOCK)


def scale_locked(replicas, epoch):
    old = sts()
    require(old["metadata"].get("annotations", {}).get(LOCK) == epoch, "Lost scale fence")
    patch_sts([
        {"op": "test", "path": "/metadata/resourceVersion", "value": meta(old, "resourceVersion")},
        {"op": "test", "path": "/metadata/annotations/streams.test~1checkpoint-epoch", "value": epoch},
        {"op": "replace", "path": "/spec/replicas", "value": replicas},
    ])


def release(epoch):
    old = sts()
    require(old["metadata"].get("annotations", {}).get(LOCK) == epoch, "Lost scale fence")
    patch_sts([
        {"op": "test", "path": "/metadata/resourceVersion", "value": meta(old, "resourceVersion")},
        {"op": "test", "path": "/metadata/annotations/streams.test~1checkpoint-epoch", "value": epoch},
        {"op": "remove", "path": "/metadata/annotations/streams.test~1checkpoint-epoch"},
    ])


def scale_external(n, check=True):
    return k("patch", "sts", STS, "--type=merge",
             "-p", json.dumps({"spec": {"replicas": n}}), actor="scaler", check=check)


def pod_identity(name=PODS[0]):
    pod = obj("pod", name)
    require(pod is not None and not pod["metadata"].get("deletionTimestamp"), "Source pod absent/terminating")
    cs = pod["status"]["containerStatuses"][0]
    require(cs["ready"] and cs["state"].get("running"), "Source container not ready")
    return {"uid": meta(pod, "uid"), "containerID": cs["containerID"],
            "restartCount": cs["restartCount"],
            "revision": pod["metadata"]["labels"]["controller-revision-hash"]}


def wait_pod(name):
    def ready():
        p = obj("pod", name)
        return p and not p["metadata"].get("deletionTimestamp") and any(
            c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))
    wait_for(ready, f"{name} Ready", 180)
    ip = obj("pod", name)["status"]["podIP"]
    wait_for(lambda: sql(ip, "SHOW TABLES") is not None, f"{name} SQL", 120)
    return ip


def absent(kind, name):
    return obj(kind, name) is None


def wait_absent(kind, name):
    wait_for(lambda: absent(kind, name), f"{kind}/{name} absent", 180)


def assert_claims(original, present):
    for name in CLAIMS:
        claim = obj("pvc", name)
        if name in present:
            require(claim is not None and meta(claim, "uid") == original[name]
                    and not claim["metadata"].get("deletionTimestamp"), f"Claim {name} was changed/deleted")
        else:
            require(claim is None, f"Claim {name} is still present")


def volume_path(name):
    require(name in CLAIMS, "Unexpected claim name")
    claim = obj("pvc", name)
    require(claim and claim["status"]["phase"] == "Bound", "Source PVC is not bound")
    pv = json.loads(k("get", "pv", claim["spec"]["volumeName"], "-o", "json",
                      namespace=False).stdout)
    ref = pv["spec"]["claimRef"]
    require((ref["namespace"], ref["name"], ref["uid"]) ==
            (NS, name, meta(claim, "uid")), "PV is not the fixture PVC")
    path = Path((pv["spec"].get("hostPath") or pv["spec"].get("local") or {})["path"]).resolve()
    require(path.is_relative_to(STORAGE_ROOT) and path != STORAGE_ROOT and path.is_dir(),
            f"Not a local-path directory of this K3s fixture: {path}")
    # The namespace and claim name are part of the local-path provisioner directory.
    require(NS in path.name and name in path.name, "Unexpected local-path volume name")
    require(pv["spec"]["persistentVolumeReclaimPolicy"] == "Delete", "Unexpected PV reclaim policy")
    return meta(pv, "name"), path


def source_path():
    return volume_path(CLAIMS[0])[1]


def current_gtid(ip, size):
    s = status(ip, "SHOW STATUS LIKE 'cluster_checkpoint_%'")
    if (s.get("cluster_checkpoint_status"), s.get("cluster_checkpoint_node_state"),
            s.get("cluster_checkpoint_size")) != ("primary", "synced", str(size)):
        return None
    value = [s["cluster_checkpoint_state_uuid"], int(s["cluster_checkpoint_state_seqno"])]
    if value[1] < 0 or not value[0]:
        return None
    if "cluster_checkpoint_last_committed" in s and int(s["cluster_checkpoint_last_committed"]) != value[1]:
        return None
    return value


def same_gtid(ips):
    states = [current_gtid(ip, len(ips)) for ip in ips]
    return states[0] if states[0] and all(x == states[0] for x in states) else None


def durable_json(path, value):
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as f:
        json.dump(value, f, sort_keys=True, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    core.fsync_path(path.parent)


def marker_dir(epoch):
    require(re.fullmatch(r"[0-9a-f]{32}", epoch), "Invalid epoch")
    return source_path() / ".streams-checkpoints" / epoch


def verify_manifest(snapshot, manifest):
    require("pq/pq.meta" in manifest and "tests/tests.meta" in manifest and "manticore.json" in manifest,
            "Incomplete frozen manifest")
    actual = {str(p.relative_to(snapshot)) for p in snapshot.rglob("*") if p.is_file()}
    require(actual == set(manifest), "Unexpected or missing checkpoint files")
    for relative, expected in manifest.items():
        p = snapshot / relative
        require(p.is_relative_to(snapshot) and ".." not in Path(relative).parts
                and not p.is_symlink() and p.is_file(), "Invalid checkpoint file")
        require(hashlib.sha256(p.read_bytes()).hexdigest() == expected, f"Checkpoint digest mismatch: {relative}")


def verify_marker(epoch, singleton=False):
    state = sts()
    require(state["metadata"].get("annotations", {}).get(LOCK) == epoch, "Lost scale fence")
    directory = marker_dir(epoch)
    marker = directory / "proof.json"
    require(marker.is_file(), "Missing verified marker")
    proof = json.loads(marker.read_text())
    require(proof["namespace"] == NS and proof["epoch"] == epoch
            and proof["sts_uid"] == meta(state, "uid")
            and proof["revision"] == state["status"]["currentRevision"]
            and proof["revision"] == state["status"]["updateRevision"], "Marker/StatefulSet mismatch")
    require(proof["source"] == pod_identity(), "Source process identity changed")
    require(meta(obj("pvc", CLAIMS[0]), "uid") == proof["claims"][CLAIMS[0]], "Source PVC UID changed")
    require(set(proof["claims"]) == set(CLAIMS), "Unexpected claim set")
    verify_manifest(directory / "snapshot", proof["manifest"])
    size = 1 if singleton else 3
    if proof.get("mode") == "postscale":
        history = directory / "retirement.json"
        require(history.is_file(), "Missing retirement record")
        record = json.loads(history.read_text())
        size = record["target_replicas"]
        require(size in (1, 2) and proof["target_replicas"] == size
                and record["epoch"] == epoch and record["sts_uid"] == proof["sts_uid"]
                and record["source"] == proof["source"] and record["claims"] == proof["claims"]
                and set(record["pods"]) == set(PODS)
                and set(record["survivors"]) == set(PODS[:size])
                and proof["survivors"] == record["survivors"]
                and record["gtid"][0] == proof["gtid"][0]
                and record["gtid"][1] <= proof["gtid"][1], "Retirement history changed")
        singleton = True  # topology has reached its target, not necessarily one replica
        require(table_tids(obj("pod", PODS[0])["status"]["podIP"]) == proof["tids"],
                "Source table TIDs changed")
        live_ips = [obj("pod", p)["status"]["podIP"] for p in PODS[:size]]
        require(all(pod_identity(p) == record["survivors"][p] for p in PODS[:size]),
                "Surviving replica identity changed")
        require(same_gtid(live_ips) == proof["gtid"], "Surviving replica GTID changed")
    if singleton:
        require(state["spec"]["replicas"] == size and state["status"]["observedGeneration"] == meta(state, "generation"),
                "Scale-down not observed")
        require(all(absent("pod", name) for name in PODS[size:]), "Retired pod is still present")
    ip = obj("pod", PODS[0])["status"]["podIP"]
    require(current_gtid(ip, size) == proof["gtid"], "Source GTID changed")
    require(logical_state(ip) == proof["state"], "Source logical state changed")
    for i, claim in enumerate(CLAIMS[1:], start=1):
        current = obj("pvc", claim)
        if current:
            require(meta(current, "uid") == proof["claims"][claim]
                    and not current["metadata"].get("deletionTimestamp"), "Claim changed")
        elif not singleton or i < size:
            raise SafetyError("Required claim missing")
    return proof


def controller(epoch, stage):
    # No deletion on preflight failures. In the real controller the entire
    # read/write fence and this identity must be restricted to one leader.
    proof = verify_marker(epoch, singleton=stage != "preflight")
    if stage == "preflight":
        return
    if stage == "crash-before":
        os.kill(os.getpid(), signal.SIGKILL)
    deleted = 0
    retired = CLAIMS[proof.get("target_replicas", 1):]
    for name in retired:
        verify_marker(epoch, singleton=True)
        claim = obj("pvc", name)
        if claim is None:
            continue
        uid = proof["claims"][name]
        require(meta(claim, "uid") == uid, "Refusing to delete recreated PVC")
        patch = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": meta(claim, "resourceVersion")},
            {"op": "test", "path": "/metadata/uid", "value": uid},
        ]
        if "annotations" not in claim["metadata"]:
            patch.append({"op": "add", "path": "/metadata/annotations", "value": {}})
        patch.extend([
            {"op": "add", "path": "/metadata/annotations/streams.test~1approved-uid", "value": uid},
            {"op": "add", "path": "/metadata/annotations/streams.test~1approved-epoch", "value": epoch},
        ])
        k("patch", "pvc", name, "--type=json", "-p", json.dumps(patch), actor="cleanup")
        verify_marker(epoch, singleton=True)
        claim = obj("pvc", name)
        require(meta(claim, "uid") == uid and claim["metadata"]["annotations"][APPROVAL_EPOCH] == epoch,
                "Approval changed")
        # API deletion is conditional on both UID and resourceVersion; it
        # cannot delete a replacement claim with the same StatefulSet name.
        options = {"apiVersion": "v1", "kind": "DeleteOptions",
                   "preconditions": {"uid": uid, "resourceVersion": meta(claim, "resourceVersion")}}
        if stage == "wrong-precondition":
            options["preconditions"]["uid"] = str(uuid.uuid4())
            result = k("delete", f"--raw=/api/v1/namespaces/{NS}/persistentvolumeclaims/{name}",
                       "-f", "-", data=json.dumps(options), actor="cleanup", check=False)
            require(result.returncode != 0 and ("UID" in result.stderr or "uid" in result.stderr),
                    f"Expected UID precondition rejection: {result.stderr}")
            require(meta(obj("pvc", name), "uid") == uid, "UID mismatch deleted a claim")
            return
        k("delete", f"--raw=/api/v1/namespaces/{NS}/persistentvolumeclaims/{name}",
          "-f", "-", data=json.dumps(options), actor="cleanup")
        wait_absent("pvc", name)
        print(f"Deleted retired claim {name} uid={uid}", flush=True)
        deleted += 1
        if stage == "crash-after-one" and deleted == 1:
            os.kill(os.getpid(), signal.SIGKILL)
    require(all(absent("pvc", claim) for claim in retired), "Cleanup incomplete")


def child(epoch, stage, expected=0, reason=None, env=None):
    result = subprocess.run([sys.executable, __file__, "--controller", stage, "--epoch", epoch],
                            text=True, capture_output=True, timeout=360, env=env)
    print(result.stdout, end="", flush=True)
    require(result.returncode == expected and (reason is None or reason in result.stderr),
            f"Controller {stage}: expected {expected}/{reason}; got {result.returncode}: {result.stderr}")
    if reason:
        print("Rejected:", reason, flush=True)


def install():
    global CREATED_NAMESPACE
    k("create", "namespace", NS, namespace=False)
    CREATED_NAMESPACE = True
    k("label", "namespace", NS, f"streams-checkpoint={NS}", namespace=False)
    for name in SA:
        apply({"apiVersion": "v1", "kind": "ServiceAccount", "metadata": {"name": name}})
        rules = [{"apiGroups": ["apps"], "resources": ["statefulsets", "statefulsets/scale"],
                  "verbs": ["get", "patch", "update"]}]
        if name == "cleanup":
            rules += [{"apiGroups": [""], "resources": ["persistentvolumeclaims"],
                       "verbs": ["get", "patch", "delete"]}]
        apply({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
               "metadata": {"name": name}, "rules": rules})
        apply({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
               "metadata": {"name": name}, "roleRef": {"apiGroup": "rbac.authorization.k8s.io",
               "kind": "Role", "name": name}, "subjects": [{"kind": "ServiceAccount", "name": name, "namespace": NS}]})

    def policy(name, api_groups, resources, operations, validations):
        apply({"apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicy",
               "metadata": {"name": name}, "spec": {"failurePolicy": "Fail",
               "matchConstraints": {"namespaceSelector": {"matchLabels": {"streams-checkpoint": NS}},
               "resourceRules": [{"apiGroups": api_groups, "apiVersions": ["v1"],
                                   "resources": resources, "operations": operations}]},
               "validations": validations}})
        apply({"apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingAdmissionPolicyBinding",
               "metadata": {"name": name}, "spec": {"policyName": name, "validationActions": ["Deny"]}})

    policy(POLICIES[0], ["apps"], ["statefulsets", "statefulsets/scale"], ["UPDATE", "DELETE"], [
        {"expression": "!has(request.subResource) || request.subResource != 'scale'",
         "message": "checkpoint: scale subresource disabled"},
        {"expression": "(has(request.subResource) && request.subResource == 'scale') || "
                       f"request.userInfo.username == '{SA['cleanup']}' || "
                       f"(request.operation == 'UPDATE' && (!has(oldObject.metadata.annotations) || !('{LOCK}' in oldObject.metadata.annotations)) "
                       f"&& (!has(object.metadata.annotations) || !('{LOCK}' in object.metadata.annotations)))",
         "message": "checkpoint: cleanup epoch held"},
    ])
    policy(POLICIES[1], [""], ["persistentvolumeclaims"], ["DELETE"], [
        {"expression": f"request.userInfo.username == '{SA['cleanup']}' && "
                       f"oldObject.metadata.name in {json.dumps(CLAIMS[1:])} && "
                       f"has(oldObject.metadata.annotations) && '{APPROVAL}' in oldObject.metadata.annotations && "
                       f"oldObject.metadata.annotations['{APPROVAL}'] == oldObject.metadata.uid && "
                       f"'{APPROVAL_EPOCH}' in oldObject.metadata.annotations && "
                       f"oldObject.metadata.annotations['{APPROVAL_EPOCH}'].size() == 32",
         "message": "checkpoint: PVC deletion not approved"},
    ])
    apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": STS},
           "spec": {"clusterIP": "None", "selector": {"app": STS}, "ports": [{"port": 9308}]}})
    apply({"apiVersion": "apps/v1", "kind": "StatefulSet",
           "metadata": {"name": STS, "annotations": {"streams.test/fixture": "true"}},
           "spec": {"replicas": 3, "serviceName": STS, "podManagementPolicy": "OrderedReady",
                    "persistentVolumeClaimRetentionPolicy": {"whenDeleted": "Retain", "whenScaled": "Retain"},
                    "selector": {"matchLabels": {"app": STS}},
                    "template": {"metadata": {"labels": {"app": STS}}, "spec": {
                        "automountServiceAccountToken": False, "terminationGracePeriodSeconds": 45,
                        "containers": [container({"name": "data"})]}},
                    "volumeClaimTemplates": [{"metadata": {"name": "data"}, "spec": {
                        "accessModes": ["ReadWriteOnce"], "storageClassName": "local-path",
                        "resources": {"requests": {"storage": "256Mi"}}}}]}})


def container(volume):
    command = """set -eu
case "$POD_NAME" in
  manticore-[0-2]) SERVER_ID=$((100 + ${POD_NAME##*-}));;
  independent-restore) SERVER_ID=103;;
  *) echo "Unexpected fixture pod name: $POD_NAME" >&2; exit 1;;
esac
cat >/tmp/checkpoint.conf <<EOF
searchd {
  server_id = $SERVER_ID
  listen = 0.0.0.0:9308:http
  listen = 0.0.0.0:9306:mysql
  listen = $POD_IP:9312
  listen = $POD_IP:9315-9325:replication
  data_dir = /var/lib/manticore
  log = /tmp/searchd.log
  pid_file = /tmp/searchd.pid
  binlog_flush = 1
  rt_flush_period = 3600
  watchdog = 0
}
EOF
if [ -f /var/lib/manticore/.fixture-new-cluster ]; then
  rm /var/lib/manticore/.fixture-new-cluster
  exec searchd --nodetach --config /tmp/checkpoint.conf --new-cluster
fi
exec searchd --nodetach --config /tmp/checkpoint.conf
"""
    return {"name": "searchd", "image": IMAGE, "imagePullPolicy": "Never",
            "command": ["/bin/sh", "-c", command],
            "env": [{"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
                    {"name": "POD_NAME", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}],
            "securityContext": {"runAsUser": 0},
            "readinessProbe": {"tcpSocket": {"port": 9308}, "periodSeconds": 1, "failureThreshold": 60},
            "volumeMounts": [{"name": volume["name"], "mountPath": str(core.CONTAINER_DATA)}]}


def wait_all():
    return [wait_pod(p) for p in PODS]


def wait_gate():
    def is_active():
        p = k("delete", "pvc", CLAIMS[1], "--dry-run=server", check=False, actor="cleanup")
        return p.returncode != 0 and "checkpoint: PVC deletion not approved" in p.stderr
    wait_for(is_active, "PVC admission policy active", 60)
    def scale_active():
        p = k("scale", "sts", STS, "--replicas=3", "--dry-run=server", actor="scaler", check=False)
        return p.returncode != 0 and "checkpoint: scale subresource disabled" in p.stderr
    wait_for(scale_active, "Scale admission policy active", 60)


def seed(ips):
    ip0, _, ip2 = ips
    sql(ip0, "CREATE TABLE pq (body text) type='pq'")
    sql(ip0, "CREATE TABLE tests (body text stored, score int, label string)")
    sql(ip0, "INSERT INTO pq(id,query,tags) VALUES (1,'alpha','old'),(2,'beta','remove')")
    sql(ip0, "INSERT INTO tests(id,body,score,label) VALUES (1,'alpha',1,'old'),(2,'beta',2,'remove')")
    sql(ip0, "FLUSH TABLE pq")
    sql(ip0, "FLUSH RAMCHUNK tests")
    sql(ip0, "CREATE CLUSTER checkpoint")
    sql(ip0, "ALTER CLUSTER checkpoint ADD pq, tests")
    for ip in ips[1:]:
        sql(ip, f"JOIN CLUSTER checkpoint AT '{ip0}:9312'")
    wait_for(lambda: same_gtid(ips), "three synchronized replicas")
    sql(ip0, "ALTER CLUSTER checkpoint UPDATE nodes")
    sql(ip0, "FLUSH TABLE pq")
    sql(ip0, "FLUSH RAMCHUNK tests")
    sql(ip2, "REPLACE INTO checkpoint:pq(id,query,tags) VALUES (1,'beta','updated'),(3,'alpha','new')")
    sql(ip2, "DELETE FROM checkpoint:pq WHERE id=2")
    sql(ip2, "UPDATE checkpoint:tests SET score=17 WHERE id=1")
    sql(ip2, "DELETE FROM checkpoint:tests WHERE id=2")
    sql(ip2, "INSERT INTO checkpoint:tests(id,body,score,label) VALUES (3,'gamma',30,'new')")
    wait_for(lambda: same_gtid(ips), "final write synchronized")
    expected = logical_state(ip2)
    require([int(r["id"]) for r in expected["pq"]] == [1, 3] and
            [int(r["id"]) for r in expected["tests"]] == [1, 3] and
            int(expected["tests"][0]["score"]) == 17 and
            [int(r["id"]) for r in expected["matches_alpha"]] == [3] and
            [int(r["id"]) for r in expected["matches_beta"]] == [1], "Invalid fixture")
    require(all(logical_state(ip) == expected for ip in ips), "Replicas differ")
    return expected


def restore_check(snapshot, expected):
    # Use a separate writable copy of exactly the frozen files. The
    # temporary Pod does not belong to the StatefulSet or the Galera cluster.
    directory = Path(tempfile.mkdtemp(prefix="streams-k8s-restore-"))
    shutil.copytree(snapshot, directory, dirs_exist_ok=True)
    name = "independent-restore"
    try:
        apply({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name},
               "spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                        "containers": [container({"name": "data"})],
                        "volumes": [{"name": "data", "hostPath": {"path": str(directory), "type": "Directory"}}]}})
        ip = wait_pod(name)
        require(logical_state(ip) == expected, "Isolated restore does not match acknowledged data")
        require(not status(ip, "SHOW STATUS LIKE 'cluster_checkpoint_%'"), "Restore joined cluster")
    finally:
        k("delete", "pod", name, "--ignore-not-found", "--wait=true", timeout=120)
        shutil.rmtree(directory)


def certify(epoch, ips, expected, claims, fd):
    source = source_path()
    directory = marker_dir(epoch)
    directory.mkdir(parents=True, exist_ok=False)
    snapshot = directory / "snapshot"
    snapshot.mkdir()
    ip = ips[0]
    gtid = same_gtid(ips)
    require(gtid and all(logical_state(i) == expected for i in ips), "Replicas not synchronized")
    require(all(locked(ip, t) == 0 for t in core.TABLES), "A table is already frozen")
    instance = pod_identity()
    state = sts()
    sql(ip, "FLUSH RAMCHUNK tests")
    sql(ip, "FLUSH ATTRIBUTES")
    res = sql(ip, "FREEZE pq,tests")
    try:
        require(not res.get("warning") and all(locked(ip, t) == 1 for t in core.TABLES), "Incomplete FREEZE")
        core.syncfs(fd)
        manifest = core.checkpoint_files(source, snapshot, res["data"])
        core.syncfs(fd)
        restore_check(snapshot, expected)
        require(same_gtid(ips) == gtid and pod_identity() == instance
                and lock_epoch() == epoch and logical_state(ip) == expected, "Checkpoint changed during restore")
        verify_manifest(snapshot, manifest)
        proof = {"namespace": NS, "epoch": epoch, "sts_uid": meta(state, "uid"),
                 "revision": state["status"]["currentRevision"], "source": instance,
                 "gtid": gtid, "claims": claims, "manifest": manifest, "state": expected}
        durable_json(directory / "proof.json", proof)
        core.fsync_path(directory.parent)
        core.syncfs(fd)
    finally:
        sql(ip, "UNFREEZE pq,tests")
    child(epoch, "preflight")
    return proof


def crash_source():
    old = pod_identity()
    cid = old["containerID"].split("://", 1)[1]
    # This kills the actual container process (not just its Kubernetes API
    # object). Kubelet must restart it on the same PVC.
    subprocess.run(["k3s", "crictl", "stop", "--timeout", "0", cid], check=True, timeout=60)
    wait_for(lambda: (obj("pod", PODS[0]) or {}).get("status", {}).get(
        "containerStatuses", [{}])[0].get("containerID") not in (None, old["containerID"]),
        "source process restarted", 180)
    return old


def main():
    require(k("get", "namespace", NS, namespace=False, check=False).returncode != 0,
            "Fixture namespace already exists")
    # A single node is required for the local-path and hostPath evidence.
    nodes = json.loads(k("get", "nodes", "-o", "json", namespace=False).stdout)["items"]
    require(len(nodes) == 1 and "k3s" in nodes[0]["status"]["nodeInfo"]["kubeletVersion"], "Not disposable single-node K3s")
    install()
    ips = wait_all()
    wait_gate()
    claims = {c: meta(obj("pvc", c), "uid") for c in CLAIMS}
    # A real scale-down racing a stale lock acquisition invalidates its RV.
    stale = sts()
    scale_external(2)
    wait_absent("pod", PODS[2])
    result = k("patch", "sts", STS, "--type=json", "-p", json.dumps(epoch_patch(uuid.uuid4().hex, stale)),
               actor="cleanup", check=False)
    require(result.returncode != 0 and not lock_epoch(), "Acquired lock using stale StatefulSet RV")
    assert_claims(claims, CLAIMS)
    scale_external(3)
    ips = wait_all()
    assert_claims(claims, CLAIMS)
    volumes = {name: volume_path(name) for name in CLAIMS}
    passed("concurrent scale-down invalidates stale lock acquisition without PVC deletion")

    source = source_path()
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    stop_scaler = threading.Event()
    stop_reads = threading.Event()
    race_errors, read_errors, reads, attempts = [], [], [], []
    scaler = reader = None
    try:
        expected = seed(ips)
        epoch = uuid.uuid4().hex
        patch_sts(epoch_patch(epoch, sts()))

        def rival_scaler():
            while not stop_scaler.is_set():
                try:
                    for n in (2, 3):
                        deny(scale_external(n, check=False), "checkpoint: cleanup epoch held")
                        attempts.append(n)
                    deny(k("scale", "sts", STS, "--replicas=3", actor="scaler", check=False),
                         "checkpoint: scale subresource disabled")
                    attempts.append("scale")
                except Exception as exc:
                    race_errors.append(str(exc))
                    return
                stop_scaler.wait(.1)

        scaler = threading.Thread(target=rival_scaler, daemon=True)
        scaler.start()
        deny(k("patch", "sts", STS, "--type=merge", "-p",
               json.dumps({"metadata": {"annotations": {LOCK: None}}, "spec": {"replicas": 3}}),
               actor="scaler", check=False), "checkpoint: cleanup epoch held")
        deny(k("delete", "pvc", CLAIMS[1], "--dry-run=server", check=False, actor="cleanup"),
             "checkpoint: PVC deletion not approved")
        deny(k("delete", "pvc", CLAIMS[0], "--dry-run=server", check=False, actor="cleanup"),
             "checkpoint: PVC deletion not approved")
        deny(k("patch", "pvc", CLAIMS[1], "--type=merge", "-p",
               json.dumps({"metadata": {"annotations": {APPROVAL: claims[CLAIMS[1]]}}}),
               actor="scaler", check=False), "forbidden")
        child(epoch, "preflight", expected=42, reason="Missing verified marker")
        assert_claims(claims, CLAIMS)

        def continuous_queries():
            while not stop_reads.is_set():
                try:
                    require(rows(ips[0], "CALL PQ('pq','alpha',0 AS docs_json)") == expected["matches_alpha"],
                            "Live percolate result changed")
                    reads.append(time.monotonic())
                except Exception as exc:
                    read_errors.append(str(exc))
                stop_reads.wait(.05)

        reader = threading.Thread(target=continuous_queries, daemon=True)
        reader.start()
        wait_for(lambda: len(reads) >= 3, "continuous reads", 10)
        tid = status(ips[0], "SHOW TABLE pq STATUS LIKE 'tid%'")
        require(int(tid["tid"]) > int(tid["tid_saved"]), "PQ metadata is not dirty")
        fault = source / "pq" / "pq.meta.new"
        fault.mkdir()
        try:
            try:
                sql(ips[0], "FREEZE tests,pq")
            except core.SQLError as exc:
                require("failed to create" in str(exc), f"Unexpected fault: {exc}")
            else:
                raise SafetyError("FREEZE succeeded despite failed metadata write")
            require(all(locked(ips[0], t) == 0 for t in core.TABLES), "FREEZE leaked a lock")
            child(epoch, "preflight", expected=42, reason="Missing verified marker")
            assert_claims(claims, CLAIMS)
        finally:
            fault.rmdir()
        passed("failed PQ metadata save rejects checkpoint and all claims remain protected")
        certify(epoch, ips, expected, claims, fd)
        stop_reads.set()
        reader.join(timeout=35)
        require(not reader.is_alive() and not read_errors and len(reads) >= 3, f"Reader failures: {read_errors}")
        passed("verified frozen checkpoint on real PVC while CALL PQ continued")
        # Reject a corrupted snapshot, then restore the original test fixture.
        file = marker_dir(epoch) / "snapshot" / "pq" / "pq.meta"
        old = file.read_bytes()
        file.write_bytes(old + b"\n")
        child(epoch, "preflight", expected=42, reason="Checkpoint digest mismatch")
        file.write_bytes(old)
        core.fsync_path(file)
        assert_claims(claims, CLAIMS)
        passed("corrupt checkpoint is rejected")
        # Kill the real source container before cleanup; the old proof may
        # no longer authorize deletion even if Galera recovers all data.
        previous = crash_source()
        ips[0] = wait_pod(PODS[0])
        wait_for(lambda: same_gtid(ips), "source rejoined after SIGKILL", 180)
        require(pod_identity() != previous, "Source identity did not change")
        child(epoch, "preflight", expected=42, reason="Source process identity changed")
        assert_claims(claims, CLAIMS)
        passed("source crash invalidates old proof; three claims retained")
        # Re-certify under the same exclusive fence, with a different epoch.
        epoch = uuid.uuid4().hex
        patch_sts(epoch_patch(epoch, sts()))
        initial_reads = reads
        reads = []
        stop_reads.clear()
        reader = threading.Thread(target=continuous_queries, daemon=True)
        reader.start()
        wait_for(lambda: len(reads) >= 3, "queries during recertification and cleanup", 10)
        proof = certify(epoch, ips, expected, claims, fd)

        scale_locked(1, epoch)
        for name in PODS[1:]:
            wait_absent("pod", name)
        wait_for(lambda: current_gtid(ips[0], 1) == proof["gtid"], "same GTID on singleton", 120)
        assert_claims(claims, CLAIMS)
        child(epoch, "wrong-precondition")
        assert_claims(claims, CLAIMS)
        passed("PVC UID precondition refuses a delete against the wrong incarnation")
        child(epoch, "crash-before", expected=-signal.SIGKILL)
        assert_claims(claims, CLAIMS)
        passed("cleanup process killed before deletion leaves all claims and fence intact")

        child(epoch, "crash-after-one", expected=-signal.SIGKILL)
        assert_claims(claims, [CLAIMS[0], CLAIMS[2]])
        require(lock_epoch() == epoch, "Scale fence lost on controller crash")
        deny(scale_external(3, check=False), "checkpoint: cleanup epoch held")
        passed("cleanup process killed after one deletion; concurrent scale-up is denied")

        # Simulate the coordinator losing API connectivity during recovery.
        # Do not stop the real API server or disable admission.
        with tempfile.TemporaryDirectory(prefix="checkpoint-no-api-") as temp:
            config = Path(temp) / "kubeconfig"
            config.write_text(json.dumps({"apiVersion": "v1", "kind": "Config",
                "clusters": [{"name": "unreachable", "cluster": {"server": "https://127.0.0.1:1",
                              "insecure-skip-tls-verify": True}}],
                "contexts": [{"name": "unreachable", "context": {"cluster": "unreachable", "user": "none"}}],
                "current-context": "unreachable", "users": [{"name": "none", "user": {"token": "fixture-unreachable"}}]}))
            child(epoch, "resume", expected=1, reason="connection refused",
                  env=dict(os.environ, KUBECONFIG=str(config)))
        assert_claims(claims, [CLAIMS[0], CLAIMS[2]])
        require(lock_epoch() == epoch, "Lost fence during coordinator API outage")
        passed("coordinator API outage fails closed and preserves remaining retired claim")

        child(epoch, "resume")
        assert_claims(claims, [CLAIMS[0]])
        require(logical_state(ips[0]) == expected, "Source data changed during cleanup")
        for name in CLAIMS[1:]:
            pv, directory = volumes[name]
            wait_absent("pv", pv)
            wait_for(lambda: not directory.exists(), f"retired local-path volume {name} removed", 120)
        require(volumes[CLAIMS[0]][1].is_dir(), "Source volume was removed")
        passed("coordinator resumes idempotently and automatically deletes only retired PVCs, PVs and local-path data")
        stop_reads.set()
        reader.join(timeout=35)
        require(not reader.is_alive() and not read_errors and len(reads) >= 3, f"Reader failures during cleanup: {read_errors}")
        passed("CALL PQ continued during recertification, scale-down and PVC deletion")

        # Cold restart on unchanged ordinal-0 PVC, using Galera's explicit
        # safe-to-bootstrap flag. Never overwrite grastate.dat in this test.
        before = pod_identity()
        sql(ips[0], "ALTER CLUSTER checkpoint UPDATE nodes")
        scale_locked(0, epoch)
        wait_absent("pod", PODS[0])
        assert_claims(claims, [CLAIMS[0]])
        grastate = source / "grastate.dat"
        require(grastate.is_file() and re.search(r"^safe_to_bootstrap:\s*1\s*$", grastate.read_text(), re.M),
                "Clean singleton did not mark itself safe to bootstrap")
        (source / ".fixture-new-cluster").touch()
        core.fsync_path(source / ".fixture-new-cluster")
        core.fsync_path(source)
        scale_locked(1, epoch)
        ips[0] = wait_pod(PODS[0])
        wait_for(lambda: current_gtid(ips[0], 1) == proof["gtid"], "cold-boot singleton GTID", 180)
        require(pod_identity()["uid"] != before["uid"] and logical_state(ips[0]) == expected,
                "Cold restart did not preserve acknowledged data")
        assert_claims(claims, [CLAIMS[0]])
        passed("cold reattachment of original PVC bootstraps same cluster and data")

        # Crash the only remaining Manticore container after the other PVCs
        # were deleted. No relying on unsafe Galera state: stop the StatefulSet,
        # quarantine active files, restore the already verified checkpoint on
        # the same retained PVC, and create a new cluster in this controlled test.
        crash_source()
        scale_locked(0, epoch)
        # OrderedReady can block scale-down of an unhealthy pod. After the
        # desired count is atomically set to zero under the fence, a normal
        # pod deletion is safe; the controller cannot recreate it.
        k("delete", "pod", PODS[0], "--ignore-not-found", "--wait=true", timeout=120)
        wait_absent("pod", PODS[0])
        assert_claims(claims, [CLAIMS[0]])
        snapshot = marker_dir(epoch) / "snapshot"
        verify_manifest(snapshot, proof["manifest"])
        quarantine = source / ".fixture-quarantine"
        quarantine.mkdir()
        for path in list(source.iterdir()):
            if path.name in (".streams-checkpoints", quarantine.name):
                continue
            path.rename(quarantine / path.name)
        shutil.copytree(snapshot, source, dirs_exist_ok=True)
        core.fsync_tree(source)
        core.syncfs(fd)
        scale_locked(1, epoch)
        ips[0] = wait_pod(PODS[0])
        require(logical_state(ips[0]) == expected and not status(ips[0], "SHOW STATUS LIKE 'cluster_checkpoint_%'"),
                "Verified checkpoint failed to recover crashed singleton")
        sql(ips[0], "CREATE CLUSTER checkpoint")
        sql(ips[0], "ALTER CLUSTER checkpoint ADD pq, tests")
        wait_for(lambda: current_gtid(ips[0], 1), "recreated singleton cluster")
        passed("after singleton crash, isolated checkpoint recovers all data without peer PVCs")

        stop_scaler.set()
        scaler.join(timeout=45)
        require(not scaler.is_alive() and not race_errors and len(attempts) >= 3, f"Concurrent scaling errors: {race_errors}")
        release(epoch)
        scale_external(3)
        ips = wait_all()
        for ip in ips[1:]:
            sql(ip, f"JOIN CLUSTER checkpoint AT '{ips[0]}:9312'")
        wait_for(lambda: same_gtid(ips), "new replicas synchronized")
        require(all(logical_state(ip) == expected for ip in ips), "Data changed after scale-up")
        require(meta(obj("pvc", CLAIMS[0]), "uid") == claims[CLAIMS[0]] and all(
            meta(obj("pvc", c), "uid") != claims[c] for c in CLAIMS[1:]), "Incorrect PVC identities after scale-up")
        passed("normal scale-up after unlock creates new PVCs and replicates all restored data")
        sql(ips[2], "INSERT INTO checkpoint:pq(id,query,tags) VALUES (4,'delta','post-recovery')")
        sql(ips[2], "INSERT INTO checkpoint:tests(id,body,score,label) VALUES (4,'delta',40,'post-recovery')")
        wait_for(lambda: same_gtid(ips), "post-recovery writes synchronized")
        updated = logical_state(ips[2])
        require([int(r["id"]) for r in updated["pq"]] == [1, 3, 4] and
                [int(r["id"]) for r in updated["tests"]] == [1, 3, 4] and
                all(logical_state(ip) == updated and
                    [int(r["id"]) for r in rows(ip, "CALL PQ('pq','delta',0 AS docs_json)")] == [4]
                    for ip in ips), "Post-recovery writes did not replicate")
        passed("new writes on ordinal 2 are accepted, replicated and searchable after recovery")
        evidence = {"checks": EVIDENCE, "checkpoint_gtid": proof["gtid"], "manifest": proof["manifest"],
                    "reads_completed": len(initial_reads) + len(reads),
                    "reads_during_recertification_and_cleanup": len(reads),
                    "max_read_gap_seconds": max(b-a for session in (initial_reads, reads) for a,b in zip(session, session[1:])),
                    "denied_concurrent_scale_attempts": len(attempts),
                    "source_pvc_uid": claims[CLAIMS[0]], "retired_pvc_uids": {c: claims[c] for c in CLAIMS[1:]},
                    "scope": "single-node K3s local-path; controlled writer; process crashes; fixture coordinator"}
        print(json.dumps(evidence, indent=2), flush=True)
        durable_json(Path(os.environ["CHECKPOINT_K8S_EVIDENCE"]), evidence)
    finally:
        stop_scaler.set()
        stop_reads.set()
        if reader:
            reader.join(timeout=35)
        if scaler:
            scaler.join(timeout=45)
        os.close(fd)


def table_tids(ip):
    return {table: status(ip, f"SHOW TABLE {table} STATUS LIKE 'tid'")["tid"]
            for table in core.TABLES}


def postscale_candidate(epoch, record, fd, race=False):
    """Disposable two-table proof; never use as an arbitrary-table production certifier."""
    target = record["target_replicas"]
    live_ips = [wait_pod(n) for n in PODS[:target]]
    ip = live_ips[0]
    directory = marker_dir(epoch)
    require(not (directory / "proof.json").exists(), "Candidate would replace an existing proof")
    require(pod_identity() == record["source"] and lock_epoch() == epoch,
            "Source or topology changed since retirement")
    state = sts()
    require(state["spec"]["replicas"] == target and state["status"]["observedGeneration"] == meta(state, "generation")
            and all(absent("pod", p) for p in PODS[target:]), "Retirement not observed")
    require(all(pod_identity(p) == record["survivors"][p] for p in PODS[:target]), "Survivor identity changed")
    assert_claims(record["claims"], CLAIMS)
    sql(ip, "FLUSH RAMCHUNK tests")
    sql(ip, "FLUSH ATTRIBUTES")
    gtid, tids = same_gtid(live_ips), table_tids(ip)
    require(gtid and gtid[0] == record["gtid"][0] and gtid[1] >= record["gtid"][1],
            "Surviving primary does not cover pre-scale history")
    expected = logical_state(ip)

    def unchanged():
        return (same_gtid(live_ips) == gtid and table_tids(ip) == tids
                and all(logical_state(node) == expected for node in live_ips)
                and all(pod_identity(p) == record["survivors"][p] for p in PODS[:target])
                and lock_epoch() == epoch)

    require(unchanged(), "Source changed before freeze")
    require(all(locked(ip, t) == 0 for t in core.TABLES), "A table is already frozen")
    snapshot = directory / "snapshot"
    snapshot.mkdir()
    res = sql(ip, "FREEZE pq,tests")
    valid = False
    try:
        require(not res.get("warning") and all(locked(ip, t) == 1 for t in core.TABLES),
                "Incomplete FREEZE")
        core.syncfs(fd)
        manifest = core.checkpoint_files(source_path(), snapshot, res["data"])
        core.syncfs(fd)
        if race:
            sql(live_ips[-1], "INSERT INTO checkpoint:pq(id,query,tags) VALUES(800,'alpha','during-copy')")
        if unchanged():
            restore_check(snapshot, expected)
            valid = unchanged()
            if valid:
                verify_manifest(snapshot, manifest)
    finally:
        sql(ip, "UNFREEZE pq,tests")
    # Do not publish a proof if unfreeze or any validation failed. A further
    # concurrent write will also be checked by the deletion coordinator.
    if not valid or not unchanged():
        shutil.rmtree(snapshot)
        return None
    proof = {"mode": "postscale", "namespace": NS, "epoch": epoch,
             "sts_uid": record["sts_uid"], "revision": state["status"]["currentRevision"],
             "source": record["source"], "gtid": gtid, "tids": tids,
             "target_replicas": target, "survivors": record["survivors"],
             "claims": record["claims"], "manifest": manifest, "state": expected}
    durable_json(directory / "proof.json", proof)
    core.fsync_path(directory.parent)
    core.syncfs(fd)
    verify_marker(epoch, singleton=True)
    return proof


def postscale_main(target=1):
    require(target in (1, 2), "Unsupported fixture target")
    require(k("get", "namespace", NS, namespace=False, check=False).returncode != 0,
            "Fixture namespace already exists")
    nodes = json.loads(k("get", "nodes", "-o", "json", namespace=False).stdout)["items"]
    require(len(nodes) == 1 and "k3s" in nodes[0]["status"]["nodeInfo"]["kubeletVersion"],
            "Not disposable single-node K3s")
    install()
    ips = wait_all()
    wait_gate()
    expected = seed(ips)
    epoch = uuid.uuid4().hex
    patch_sts(epoch_patch(epoch, sts()))
    state = sts()
    initial = same_gtid(ips)
    require(initial is not None, "No common GTID before retirement")
    claims = {c: meta(obj("pvc", c), "uid") for c in CLAIMS}
    volumes = {c: volume_path(c) for c in CLAIMS}
    record = {"epoch": epoch, "sts_uid": meta(state, "uid"), "source": pod_identity(),
              "gtid": initial, "claims": claims, "target_replicas": target,
              "survivors": {p: pod_identity(p) for p in PODS[:target]},
              "pods": {p: meta(obj("pod", p), "uid") for p in PODS}}
    fd = os.open(source_path(), os.O_RDONLY | os.O_DIRECTORY)
    directory = marker_dir(epoch)
    directory.mkdir(parents=True, exist_ok=False)
    durable_json(directory / "retirement.json", record)
    core.fsync_path(directory.parent)
    core.syncfs(fd)
    stop_writer = threading.Event()
    stop_reader = threading.Event()
    stop_scaler = threading.Event()
    pq_acks, rt_acks, write_errors, reads, read_errors, attempts, scale_errors = ([] for _ in range(7))

    def writer():
        for i in range(100, 300):
            if stop_writer.is_set():
                return
            try:
                sql(ips[2], f"INSERT INTO checkpoint:pq(id,query,tags) VALUES({i},'alpha','retiring')")
                pq_acks.append(i)
                sql(ips[2], f"INSERT INTO checkpoint:tests(id,body,score,label) VALUES({i},'delta',1,'retiring')")
                rt_acks.append(i)
            except Exception as exc:
                write_errors.append(str(exc))
                return
            stop_writer.wait(.03)

    def reader():
        while not stop_reader.is_set():
            try:
                require(rows(ips[0], "CALL PQ('pq','beta',0 AS docs_json)") == expected["matches_beta"],
                        "Live query result changed")
                reads.append(time.monotonic())
            except Exception as exc:
                read_errors.append(str(exc))
                return
            stop_reader.wait(.05)

    def rival_scaler():
        while not stop_scaler.is_set():
            try:
                deny(scale_external(3, check=False), "checkpoint: cleanup epoch held")
                attempts.append(1)
            except Exception as exc:
                scale_errors.append(str(exc))
                return
            stop_scaler.wait(.1)

    threads = [threading.Thread(target=f, daemon=True) for f in (writer, reader, rival_scaler)]
    for t in threads:
        t.start()
    try:
        wait_for(lambda: len(pq_acks) >= 5 and len(rt_acks) >= 5 and len(reads) >= 3,
                 "live retiring writer and queries", 20)
        # Both original PVCs must persist while the pods depart.
        scale_locked(target, epoch)
        wait_absent("pod", PODS[2])
        stop_writer.set()
        threads[0].join(timeout=35)
        require(not threads[0].is_alive(), "Writer did not finish")
        for name in PODS[target:]:
            wait_absent("pod", name)
        wait_for(lambda: same_gtid(ips[:target]) and sts()["status"]["observedGeneration"] == meta(sts(), "generation"),
                 "survivors primary/synced and scale-down observed")
        final = logical_state(ips[0])
        require(all(logical_state(i) == final for i in ips[:target]), "Surviving replicas disagree")
        require(set(pq_acks) <= {int(r["id"]) for r in final["pq"]}
                and set(rt_acks) <= {int(r["id"]) for r in final["tests"]},
                "Surviving primary lacks acknowledged writes from a retired replica")
        assert_claims(claims, CLAIMS)
        child(epoch, "resume", expected=42, reason="Missing verified marker")
        passed("post-scale: acknowledged PQ and RT writes survive retirement, all PVCs remain")

        require(postscale_candidate(epoch, record, fd, race=True) is None, "Raced candidate falsely certified")
        child(epoch, "resume", expected=42, reason="Missing verified marker")
        assert_claims(claims, CLAIMS)
        passed("post-scale: concurrent mutation invalidates candidate and deletion is rejected")

        wait_for(lambda: same_gtid(ips[:target]), "survivors agree after raced copy")
        proof = postscale_candidate(epoch, record, fd)
        require(proof is not None, "Quiet interval was not certified")
        require(set(pq_acks) | {800} <= {int(r["id"]) for r in proof["state"]["pq"]}
                and set(rt_acks) <= {int(r["id"]) for r in proof["state"]["tests"]},
                "Independent restore omitted retiring writes")
        child(epoch, "wrong-precondition")
        assert_claims(claims, CLAIMS)
        # A new write after certification must conservatively invalidate the
        # deletion authorization in this experiment, even if it is not present
        # on either retired replica. Keep both claims and certify again.
        sql(ips[target-1], "INSERT INTO checkpoint:pq(id,query,tags) VALUES(900,'alpha','after-proof')")
        wait_for(lambda: 900 in {int(r["id"]) for r in logical_state(ips[0])["pq"]}, "post-proof write applied")
        child(epoch, "resume", expected=42, reason="Source table TIDs changed")
        assert_claims(claims, CLAIMS)
        wait_for(lambda: same_gtid(ips[:target]), "survivors agree after post-proof write")
        (directory / "proof.json").unlink()
        core.fsync_path(directory)
        shutil.rmtree(directory / "snapshot")
        proof = postscale_candidate(epoch, record, fd)
        require(proof is not None and 900 in {int(r["id"]) for r in proof["state"]["pq"]},
                "Recertification omitted the post-proof write")
        passed("post-scale: post-certificate write rejected; quiet recertification includes it")

        child(epoch, "crash-after-one", expected=-signal.SIGKILL)
        assert_claims(claims, CLAIMS[:target] + CLAIMS[target+1:])
        require(lock_epoch() == epoch, "Epoch lost after coordinator crash")
        deny(scale_external(3, check=False), "checkpoint: cleanup epoch held")
        child(epoch, "resume")
        assert_claims(claims, CLAIMS[:target])
        for c in CLAIMS[target:]:
            pv, path = volumes[c]
            wait_absent("pv", pv)
            wait_for(lambda: not path.exists(), f"retired fixture PV {c} removed")
        require(all(logical_state(ip) == proof["state"] for ip in ips[:target])
                and all(volumes[c][1].is_dir() for c in CLAIMS[:target]),
                "Source data changed during cleanup")
        passed("post-scale: real retired PVCs and local-path PVs deleted with crash-safe resumption")

        stop_reader.set()
        stop_scaler.set()
        for t in threads:
            t.join(timeout=35)
        require(not any(t.is_alive() for t in threads) and not read_errors and not scale_errors
                and reads and attempts, (read_errors, scale_errors))
        release(epoch)
        scale_external(3)
        restarted = wait_all()
        for ip in restarted[target:]:
            sql(ip, f"JOIN CLUSTER checkpoint AT '{restarted[0]}:9312'")
        wait_for(lambda: same_gtid(restarted), "fresh replicas synchronized")
        require(all(logical_state(ip) == proof["state"] for ip in restarted), "New replicas lack checkpoint data")
        require(all(meta(obj("pvc", c), "uid") == claims[c] for c in CLAIMS[:target])
                and all(meta(obj("pvc", c), "uid") != claims[c] for c in CLAIMS[target:]),
                "Unexpected recreated claim UIDs")
        passed("post-scale: scale-up creates fresh PVCs and replicates the verified state")
        evidence = {"checks": EVIDENCE, "target_replicas": target, "pq_acked_on_retiring_node": len(pq_acks),
                    "rt_acked_on_retiring_node": len(rt_acks), "retiring_writer_errors": len(write_errors),
                    "reads_completed": len(reads), "denied_scale_attempts": len(attempts),
                    "pre_retirement_gtid": record["gtid"], "checkpoint_gtid": proof["gtid"],
                    "scope": "single-node disposable K3s; bounded two-table fixture; not production"}
        print(json.dumps(evidence, indent=2), flush=True)
        durable_json(Path(os.environ["CHECKPOINT_K8S_EVIDENCE"]), evidence)
    finally:
        stop_writer.set()
        stop_reader.set()
        stop_scaler.set()
        for t in threads:
            t.join(timeout=35)
        os.close(fd)


def cleanup(failed):
    if failed:
        print(k("get", "sts,pods,pvc", "-o", "wide", check=False).stdout)
        print(k("get", "events", "--sort-by=.lastTimestamp", check=False).stdout)
        for pod in PODS + ["independent-restore"]:
            if obj("pod", pod):
                print(k("exec", pod, "--", "tail", "-n", "100", "/tmp/searchd.log", check=False).stdout)
                print(k("logs", pod, "--previous", "--tail=50", check=False).stdout)
    for p in POLICIES:
        k("delete", "validatingadmissionpolicybinding", p, "--ignore-not-found", "--wait=false", check=False, namespace=False)
        k("delete", "validatingadmissionpolicy", p, "--ignore-not-found", "--wait=false", check=False, namespace=False)
    k("delete", "namespace", NS, "--ignore-not-found", "--wait=false", check=False, namespace=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--controller", choices=["preflight", "wrong-precondition", "crash-before", "crash-after-one", "resume"])
    parser.add_argument("--epoch")
    parser.add_argument("--postscale", action="store_true")
    parser.add_argument("--postscale-target", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    if args.controller:
        try:
            controller(args.epoch, args.controller)
        except SafetyError as exc:
            print(str(exc), file=sys.stderr)
            sys.exit(42)
        finally:
            shutil.rmtree(core.ROOT)
    else:
        failed = True
        # Check before entering the finally: never delete a preexisting namespace.
        require(k("get", "namespace", NS, namespace=False, check=False).returncode != 0,
                "Refusing to reuse existing fixture namespace")
        try:
            if args.postscale:
                postscale_main(args.postscale_target)
            else:
                main()
            failed = False
        finally:
            if CREATED_NAMESPACE:
                cleanup(failed)
            shutil.rmtree(core.ROOT)
