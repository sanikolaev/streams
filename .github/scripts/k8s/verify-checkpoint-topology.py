#!/usr/bin/env python3
"""Exercise the opt-in policy and real scaler in the disposable Streams CI."""
import concurrent.futures
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request

NS = os.environ["APP_NAMESPACE"]
RELEASE = os.environ["RELEASE_NAME"]
PIPELINE = os.environ["PIPELINE"]
MATCH = re.fullmatch(re.escape(RELEASE) + r"-m([1-9][0-9]*)-pipeline", PIPELINE)
if os.environ.get("GITHUB_ACTIONS") != "true" or not MATCH:
    raise SystemExit("Only run on the disposable GitHub Actions pipeline")
STREAM = MATCH.group(1)
KEY = "manticoresearch.com/checkpoint-epoch"
PTR = "/metadata/annotations/" + KEY.replace("/", "~1")
GROUP = f"streams-checkpoint-operators:{NS}:{RELEASE}"
UI = ["--as", f"system:serviceaccount:{NS}:ui-admin-sa-{NS}"]


def run(cmd, check=True, timeout=45):
    result = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"{cmd}: {result.stderr} {result.stdout}")
    return result


def k(*argv, actor=(), check=True):
    return run(["kubectl", "-n", NS, "--request-timeout=15s",
                *actor, *argv], check=check)


def data(*argv):
    return json.loads(k(*argv, "-o", "json").stdout)


def sts():
    return data("get", "statefulset", PIPELINE)


def denied(result, message):
    if result.returncode == 0 or message not in result.stderr:
        raise AssertionError(f"Expected admission denial {message!r}: {result.stdout} {result.stderr}")
    print("PASS:", message, flush=True)


def patch(ops, actor=UI, dry=True, check=True):
    return k("patch", "statefulset", PIPELINE, "--type=json", "-p",
             json.dumps(ops), *(["--dry-run=server"] if dry else []),
             actor=actor, check=check)


def hold(epoch):
    assert sts()["metadata"].get("annotations", {}).get(KEY) == epoch


def wait(fn, message, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if fn():
            return
        time.sleep(1)
    raise RuntimeError(message)


def main():
    ctx = run(["kubectl", "config", "current-context"]).stdout.strip()
    guard = [sys.executable, "backup/checkpoint-topology.py", "--context", ctx,
             "--namespace", NS, "--statefulset", PIPELINE, "--as-user",
             "streams-checkpoint-ci", "--as-group", GROUP]
    manifest = run(["helm", "template", RELEASE, "helm-chart", "--namespace", NS,
                    "--kube-version", "v1.32.5", "--show-only",
                    "templates/checkpoint-guard.yaml", "--set", "checkpointGuard.enabled=true",
                    "--set", f"checkpointGuard.pipelineIds[0]={STREAM}"]).stdout
    with tempfile.TemporaryDirectory() as tmp:
        path = pathlib.Path(tmp) / "guard.yaml"
        path.write_text(manifest)
        k("apply", "-f", str(path))
        epoch = None
        forward = None
        try:
            initial = sts()
            replicas = initial["spec"]["replicas"]
            assert replicas >= 1
            change = {"op": "replace", "path": "/spec/replicas", "value": replicas + 1}
            stale_patch = [
                {"op": "test", "path": "/metadata/resourceVersion", "value": initial["metadata"]["resourceVersion"]},
                change,
            ]

            def scale_denied():
                res = k("scale", f"statefulset/{PIPELINE}", f"--replicas={replicas + 1}",
                        "--dry-run=server", actor=UI, check=False)
                return res.returncode != 0 and "checkpoint guard: use full StatefulSet CAS patch" in res.stderr

            try:
                wait(scale_denied, "Scale admission policy did not become active", seconds=20)
            except RuntimeError:
                r = k("scale", f"statefulset/{PIPELINE}", f"--replicas={replicas + 1}",
                      "--dry-run=server", actor=UI, check=False)
                print("scale result:", r.returncode, r.stdout, r.stderr, flush=True)
                r = k("patch", "statefulset", PIPELINE, "--subresource=scale", "--type=merge",
                      "-p", json.dumps({"spec": {"replicas": replicas + 1}}),
                      "--dry-run=server", actor=UI, check=False)
                print("scale patch result:", r.returncode, r.stdout, r.stderr, flush=True)
                print(k("get", "validatingadmissionpolicy,validatingadmissionpolicybinding",
                        "-o", "yaml").stdout, flush=True)
                raise
            # Wait for all three policies, not just a successful apply.
            claim = f"data-{PIPELINE}-0"
            def ready():
                pvc = k("delete", "pvc", claim, "--dry-run=server", actor=UI, check=False)
                retention = patch([{"op": "add", "path": "/spec/persistentVolumeClaimRetentionPolicy",
                                    "value": {"whenScaled": "Delete", "whenDeleted": "Retain"}}],
                                  check=False)
                service = k("delete", "service", f"m{STREAM}-pipeline", "--dry-run=server", actor=UI, check=False)
                return (service.returncode != 0 and "pipeline Service deletion denied" in service.stderr
                        and pvc.returncode != 0 and "PVC deletion is disabled" in pvc.stderr
                        and retention.returncode != 0 and "requires Retain" in retention.stderr)

            try:
                wait(ready, "PVC/retention policy did not become active", seconds=20)
            except RuntimeError:
                for result in [
                    k("delete", "pvc", claim, "--dry-run=server", actor=UI, check=False),
                    patch([{"op": "add", "path": "/spec/persistentVolumeClaimRetentionPolicy",
                            "value": {"whenScaled": "Delete", "whenDeleted": "Retain"}}], check=False),
                ]:
                    print("policy result:", result.returncode, result.stdout, result.stderr, flush=True)
                print(k("get", "validatingadmissionpolicy,validatingadmissionpolicybinding",
                        "-o", "yaml").stdout, flush=True)
                raise
            denied(k("delete", "statefulset", PIPELINE, "--dry-run=server", actor=UI, check=False),
                   "checkpoint guard: StatefulSet deletion denied")
            denied(k("delete", "service", f"m{STREAM}-pipeline", "--dry-run=server", actor=UI, check=False),
                   "checkpoint guard: pipeline Service deletion denied")
            # Outside a held epoch a full StatefulSet patch is still allowed.
            patch([change])
            print("PASS: unlocked full StatefulSet patch allowed", flush=True)
            annotations = sts()["metadata"].get("annotations")
            add = {"op": "add", "path": PTR, "value": "1" * 32} if annotations is not None else {
                "op": "add", "path": "/metadata/annotations", "value": {KEY: "1" * 32}}
            denied(patch([add], check=False), "checkpoint topology lock: StatefulSet update denied")
            # Separate processes race the same durable CAS acquire. One succeeds;
            # the failed contender must not change the epoch and has no expiry.
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                outcomes = list(pool.map(lambda _: run(guard + ["acquire"], check=False), range(2)))
            winners = [json.loads(r.stdout) for r in outcomes if r.returncode == 0]
            assert len(winners) == 1, [(r.returncode, r.stdout, r.stderr) for r in outcomes]
            epoch = winners[0]["epoch"]
            hold(epoch)
            assert run(guard + ["acquire"], check=False).returncode != 0
            print("PASS: one of two concurrent acquisitions succeeded; persisted after process exit", flush=True)

            # Actual UI/scaler service account may not change the topology, clear
            # the lock, enable Delete retention, or orphan the controller.
            for operation in [
                [change],
                [{"op": "remove", "path": PTR}],
                [{"op": "add", "path": "/spec/template/metadata/annotations/example", "value": "changed"}],
            ]:
                # The pod-template annotations map is present in the actual chart.
                denied(patch(operation, check=False), "checkpoint topology lock: StatefulSet update denied")
            denied(k("delete", "statefulset", PIPELINE, "--cascade=orphan", "--dry-run=server",
                     actor=UI, check=False), "checkpoint guard: StatefulSet deletion denied")
            denied(k("delete", "service", f"m{STREAM}-pipeline-replication", "--dry-run=server", actor=UI, check=False),
                   "checkpoint guard: pipeline Service deletion denied")
            denied(k("delete", "pvc", claim, "--dry-run=server", actor=UI, check=False),
                   "PVC deletion is disabled")
            denied(k("scale", f"statefulset/{PIPELINE}", f"--replicas={replicas + 1}",
                     "--dry-run=server", actor=UI, check=False), "checkpoint guard: use full StatefulSet CAS patch")
            denied(patch([change], actor=["--as", "streams-checkpoint-ci", "--as-group", GROUP],
                         check=False), "checkpoint topology lock: StatefulSet update denied")
            assert run(guard + ["release", "--epoch", "0" * 32], check=False).returncode != 0

            if os.environ.get("CHECKPOINT_POLICY_ONLY") != "1":
                # The real Java worker uses this PHP scaler Service, not a fake client.
                # Send both high- and low-lag reports while the actual pipeline serves queries.
                pod = data("get", "pod", PIPELINE + "-0")
                worker = next(c for c in pod["spec"]["containers"] if c["name"].endswith("-worker"))
                manticore = next(c for c in pod["spec"]["containers"] if c["name"].endswith("-manticore"))
                service = next(v["value"] for v in worker["env"] if v["name"] == "SCALER_HOST")
                port = data("get", "service", service)["spec"]["ports"][0]["port"]
                forward = subprocess.Popen(["kubectl", "-n", NS, "port-forward",
                                            f"service/{service}", f"18081:{port}",
                                            "--address", "127.0.0.1"],
                                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                def health():
                    try:
                        with opener.open("http://127.0.0.1:18081/?health=1", timeout=2) as response:
                            return response.read() == b"OK"
                    except OSError:
                        return False
                wait(health, "Scaler port-forward not ready")
                before = k("exec", PIPELINE + "-0", "-c", manticore["name"], "--",
                           "sh", "-ec", 'mysql -h0 -P"$MANTICORE_PORT" --skip-table --batch --raw --skip-column-names -e "SELECT count(*) FROM pq"').stdout
                assert before.strip().isdigit(), before
                for lag in (0, 1_000_000):
                    params = urllib.parse.urlencode({
                        "label": "m" + STREAM, "minThreads": 1, "maxThreads": replicas + 1,
                        "lag": lag, "groupLag": lag, "groupMembers": replicas,
                        "groupStable": 1, "groupPartitions": replicas + 2,
                        "lastQueryProcessingTime": 0, "batchSize": 100, "maxBatchSize": 100,
                    }).encode()
                    with opener.open("http://127.0.0.1:18081/", data=params, timeout=25) as response:
                        report = json.load(response)
                    assert report["status"] == "success" and "checkpoint topology lock" in report.get("reason", ""), report
                    assert "threads" not in report, report
                    hold(epoch)
                after = k("exec", PIPELINE + "-0", "-c", manticore["name"], "--",
                          "sh", "-ec", 'mysql -h0 -P"$MANTICORE_PORT" --skip-table --batch --raw --skip-column-names -e "SELECT count(*) FROM pq"').stdout
                assert before == after, (before, after)
                assert sts()["spec"]["replicas"] == replicas
                print("PASS: actual scaler held both scale directions; actual Manticore still answered SELECT", flush=True)

            released = json.loads(run(guard + ["release", "--epoch", epoch]).stdout)
            assert released["epoch"] is None
            epoch = None
            # A pre-acquisition scaler request cannot apply after release either:
            # resourceVersion changed. This is a real, non-dry-run precondition.
            assert patch(stale_patch, dry=False, check=False).returncode != 0
            assert sts()["spec"]["replicas"] == replicas
            patch([change])
            print("PASS: stale scaler CAS rejected; normal patch allowed after release", flush=True)
            # A persisted observation is diagnostic even when it survives a
            # coordinator restart. Run a real one-step scale in the disposable
            # pause-pod fixture, without affecting the application pipeline.
            if os.environ.get("CHECKPOINT_POLICY_ONLY") == "1":
                patch([change], dry=False)
                k("rollout", "status", "statefulset/" + PIPELINE, "--timeout=180s")
                before = sts()
                old_count = before["spec"]["replicas"]
                assert old_count == replicas + 1
                pods = [data("get", "pod", f"{PIPELINE}-{i}") for i in range(old_count)]
                claims = [data("get", "pvc", f"data-{PIPELINE}-{i}") for i in range(old_count)]
                # Use the production PHP observation constructor on live
                # Kubernetes objects, not a fabricated list of identities.
                payload = json.dumps([before, replicas, pods, claims])
                php = subprocess.run(
                    ["php", "-r", "require 'docker/scaler/decision.php'; "
                     "$a = json_decode(stream_get_contents(STDIN), true); "
                     "echo json_encode(ScalingDecision::retirementObservation(...$a));"],
                    input=payload, text=True, capture_output=True, timeout=20, check=True,
                )
                observation = json.loads(php.stdout)
                assert observation is not None, php.stdout
                key = "manticoresearch.com/retirement-observation"
                pointer = "/metadata/annotations/" + key.replace("/", "~1")
                ops = [
                    {"op": "test", "path": "/metadata/uid", "value": before["metadata"]["uid"]},
                    {"op": "test", "path": "/metadata/resourceVersion", "value": before["metadata"]["resourceVersion"]},
                    {"op": "replace", "path": "/spec/replicas", "value": replicas},
                    {"op": "add", "path": pointer, "value": json.dumps(observation)}
                    if "annotations" in before["metadata"] else
                    {"op": "add", "path": "/metadata/annotations", "value": {key: json.dumps(observation)}},
                ]
                patch(ops, dry=False)
                k("rollout", "status", "statefulset/" + PIPELINE, "--timeout=180s")
                for _ in range(2):
                    status = json.loads(run(guard + ["status"]).stdout)["retirement"]
                    assert status["state"] == "observed-topology-only", status
                    assert status["cleanupAuthorized"] is False, status
                    assert status["observation"]["replicas"][-1]["claimUid"] == claims[-1]["metadata"]["uid"]
                retired_claim = claims[-1]["metadata"]["name"]
                assert data("get", "pvc", retired_claim)["metadata"]["uid"] == claims[-1]["metadata"]["uid"]
                denied(k("delete", "pvc", retired_claim, "--dry-run=server", actor=UI, check=False),
                       "PVC deletion is disabled")
                # Real later topology changes invalidate the old generation
                # even if a non-scaler actor leaves the observation intact.
                patch([change], dry=False)
                k("rollout", "status", "statefulset/" + PIPELINE, "--timeout=180s")
                patch([{"op": "replace", "path": "/spec/replicas", "value": replicas}], dry=False)
                k("rollout", "status", "statefulset/" + PIPELINE, "--timeout=180s")
                status = json.loads(run(guard + ["status"]).stdout)["retirement"]
                assert status["state"] == "stale" and status["cleanupAuthorized"] is False, status
                print("PASS: real retirement observation survived independent status processes; later topology invalidated it", flush=True)

        finally:
            if forward is not None:
                forward.terminate()
                forward.wait(timeout=15)
            # Only the disposable test owns these objects. Do not use this
            # teardown on production or clear an epoch belonging to another owner.
            if epoch is not None:
                run(guard + ["release", "--epoch", epoch], check=False)
            k("delete", "-f", str(path), "--ignore-not-found", check=False)


if __name__ == "__main__":
    main()
