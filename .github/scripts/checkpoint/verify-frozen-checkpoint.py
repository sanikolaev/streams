#!/usr/bin/env python3
"""Research fixture only. No Kubernetes resources or production endpoints.

Run against the CI-built Manticore image. A single controlled writer stops before
the checkpoint; this is NOT a production write/admission fence.
"""
import ctypes
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request

IMAGE = os.environ.get("MANTICORE_IMAGE", "test-kit-light:img")
ROOT = Path(tempfile.mkdtemp(prefix="streams-checkpoint-"))
PREFIX = "streams-checkpoint-" + ROOT.name.rsplit("-", 1)[-1]
NETWORK = PREFIX + "-net"
NAMES = []
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
LIBC = ctypes.CDLL(None, use_errno=True)
LIBC.syncfs.argtypes = [ctypes.c_int]
LIBC.syncfs.restype = ctypes.c_int
TABLES = ("pq", "tests")
CONTAINER_DATA = PurePosixPath("/var/lib/manticore")


def docker(*args, capture=False, check=True):
    result = subprocess.run(["docker", *args], check=check, text=True,
                            stdout=subprocess.PIPE if capture else None, timeout=90)
    return result.stdout.strip() if capture else None


class SQLError(RuntimeError):
    pass


def sql(ip, statement):
    url = f"http://{ip}:9308/sql?mode=raw"
    try:
        with OPENER.open(urllib.request.Request(url, statement.encode()), timeout=30) as response:
            result = json.load(response)
    except urllib.error.HTTPError as exc:
        raise SQLError(f"{statement}: HTTP {exc.code}: {exc.read().decode()}") from exc
    if isinstance(result, dict):
        result = [result]
    if not isinstance(result, list) or len(result) != 1 or not isinstance(result[0], dict):
        raise RuntimeError(f"Unexpected SQL response: {result}")
    result = result[0]
    if result.get("error"):
        raise SQLError(f"{statement}: {result['error']}")
    return result


def rows(ip, statement):
    return sql(ip, statement).get("data", [])


def status(ip, statement):
    return {str(list(row.values())[0]): str(list(row.values())[1])
            for row in rows(ip, statement)}


def wait_for(fn, description, seconds=120):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            if fn():
                return
        except (OSError, SQLError, ValueError) as exc:
            last = exc
        time.sleep(.4)
    raise RuntimeError(f"Timeout: {description}; last error: {last}")


def start_node(label, directory, binlog_flush=1):
    if binlog_flush not in (1, 2):
        raise ValueError("Unsupported benchmark binlog_flush")
    name = PREFIX + "-" + label
    directory.mkdir(exist_ok=True)
    NAMES.append(name)
    # Use the exact same mount path on the cluster nodes and disposable restore.
    # Bind logs/pid outside the data directory so no runtime file is in the copy.
    command = """set -eu
ip=$(hostname -i)
cat >/tmp/checkpoint.conf <<EOF
searchd {
  listen = 0.0.0.0:9308:http
  listen = 0.0.0.0:9306:mysql
  listen = $ip:9312
  listen = $ip:9315-9325:replication
  data_dir = /var/lib/manticore
  log = /tmp/searchd.log
  pid_file = /tmp/searchd.pid
  binlog_flush = 1
  rt_flush_period = 3600
  watchdog = 0
}
EOF
exec searchd --nodetach --config /tmp/checkpoint.conf
"""
    command = command.replace("binlog_flush = 1", f"binlog_flush = {binlog_flush}")
    docker("run", "-d", "--name", name, "--network", NETWORK,
           "--user", "0", "-e", "MANTICORE_NO_BUDDY=1",
           "--mount", f"type=bind,source={directory},target={CONTAINER_DATA}",
           "--entrypoint", "/bin/sh", IMAGE, "-c", command)
    ip = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                name, capture=True)
    wait_for(lambda: sql(ip, "SHOW TABLES") is not None, f"start {name}")
    return name, ip


def cluster_state(ip):
    values = status(ip, "SHOW STATUS LIKE 'cluster_checkpoint_%'")
    if (values.get("cluster_checkpoint_status") != "primary" or
            values.get("cluster_checkpoint_node_state") != "synced" or
            values.get("cluster_checkpoint_size") != "3"):
        return None
    uuid = values["cluster_checkpoint_state_uuid"]
    seq = int(values["cluster_checkpoint_state_seqno"])
    if not uuid or seq < 0:
        return None
    last = values.get("cluster_checkpoint_last_committed")
    if last is not None and int(last) != seq:
        return None
    return uuid, seq


def equal_gtid(nodes):
    states = [cluster_state(ip) for ip in nodes]
    return states[0] if states[0] and all(s == states[0] for s in states) else None


def logical_state(ip):
    return {
        "pq": rows(ip, "SELECT id,query,tags,filters FROM pq ORDER BY id ASC LIMIT 1000"),
        "tests": rows(ip, "SELECT id,body,score,label FROM tests ORDER BY id ASC LIMIT 1000"),
        "pq_schema": rows(ip, "DESCRIBE pq"),
        "tests_schema": rows(ip, "DESCRIBE tests"),
        "matches_alpha": rows(ip, "CALL PQ('pq','alpha',0 AS docs_json)"),
        "matches_beta": rows(ip, "CALL PQ('pq','beta',0 AS docs_json)"),
    }


def locked(ip, table):
    return int(status(ip, f"SHOW TABLE {table} STATUS LIKE 'locked'")["locked"])


def syncfs(fd):
    if LIBC.syncfs(fd):
        errno = ctypes.get_errno()
        raise OSError(errno, os.strerror(errno))


def fsync_path(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_tree(directory):
    for root, dirs, files in os.walk(directory, topdown=False):
        for filename in files:
            fsync_path(Path(root) / filename)
        fsync_path(root)


def checkpoint_files(source, destination, files):
    """Copy exactly the frozen list, plus the catalog needed for isolated restore."""
    manifest = {}
    for row in files:
        path = PurePosixPath(row["normalized"])
        relative = path.relative_to(CONTAINER_DATA)
        if not relative.parts or relative.parts[0] not in TABLES or ".." in relative.parts:
            raise RuntimeError(f"File outside the supported fixture table paths: {path}")
        src = source / str(relative)
        if src.is_symlink() or not src.is_file():
            raise RuntimeError(f"Unexpected frozen file: {src}")
        dst = destination / str(relative)
        dst.parent.mkdir(parents=True, exist_ok=True)
        fsync_path(src)
        shutil.copyfile(src, dst)
        digest = hashlib.sha256(dst.read_bytes()).hexdigest()
        if hashlib.sha256(src.read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"Frozen source changed: {src}")
        manifest[str(relative)] = digest
    if "pq/pq.meta" not in manifest or "tests/tests.meta" not in manifest:
        raise RuntimeError(f"FREEZE did not return both table metadata files: {manifest}")
    catalog = json.loads((source / "manticore.json").read_text())
    if not set(TABLES).issubset(catalog["indexes"]):
        raise RuntimeError("Incomplete table catalog")
    # Restore tests must NOT rejoin the live cluster; no binlogs are copied.
    # The source catalog remains untouched.
    catalog["clusters"] = {}
    dst = destination / "manticore.json"
    dst.write_text(json.dumps(catalog, indent=2))
    manifest["manticore.json"] = hashlib.sha256(dst.read_bytes()).hexdigest()
    fsync_tree(destination)
    fsync_path(destination.parent)
    return manifest


def main():
    docker("network", "create", NETWORK)
    source = ROOT / "node0"
    source.mkdir()
    # Open the filesystem before the writes to retain writeback-error tracking.
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    stop = threading.Event()
    reader = None
    reads = []
    read_errors = []
    try:
        node0, ip0 = start_node("0", source)
        _, ip1 = start_node("1", ROOT / "node1")
        _, ip2 = start_node("2", ROOT / "node2")
        nodes = [ip0, ip1, ip2]
        sql(ip0, "CREATE TABLE pq (body text) type='pq'")
        sql(ip0, "CREATE TABLE tests (body text stored, score int, label string)")
        sql(ip0, "INSERT INTO pq(id,query,tags) VALUES (1,'alpha','old'),(2,'beta','remove')")
        sql(ip0, "INSERT INTO tests(id,body,score,label) VALUES (1,'alpha',1,'old'),(2,'beta',2,'remove')")
        sql(ip0, "FLUSH TABLE pq")
        sql(ip0, "FLUSH RAMCHUNK tests")
        sql(ip0, "CREATE CLUSTER checkpoint")
        sql(ip0, "ALTER CLUSTER checkpoint ADD pq, tests")
        sql(ip1, f"JOIN CLUSTER checkpoint AT '{ip0}:9312'")
        sql(ip2, f"JOIN CLUSTER checkpoint AT '{ip0}:9312'")
        wait_for(lambda: equal_gtid(nodes), "three synchronized replicas")
        sql(ip0, "FLUSH TABLE pq")
        sql(ip0, "FLUSH RAMCHUNK tests")

        # Latest changes are acknowledged on the highest ordinal, not node 0.
        # Exercise replacements, deletes, attribute updates and dirty PQ metadata.
        sql(ip2, "REPLACE INTO checkpoint:pq(id,query,tags) VALUES (1,'beta','updated'),(3,'alpha','new')")
        sql(ip2, "DELETE FROM checkpoint:pq WHERE id=2")
        sql(ip2, "UPDATE checkpoint:tests SET score=17 WHERE id=1")
        sql(ip2, "DELETE FROM checkpoint:tests WHERE id=2")
        sql(ip2, "INSERT INTO checkpoint:tests(id,body,score,label) VALUES (3,'gamma',30,'new')")

        # The single test writer is now stopped. No DDL or other freezes are allowed.
        wait_for(lambda: equal_gtid(nodes), "same GTID after final write")
        gtid = equal_gtid(nodes)
        expected = logical_state(ip2)
        assert [int(r["id"]) for r in expected["pq"]] == [1, 3], expected
        assert [int(r["id"]) for r in expected["tests"]] == [1, 3], expected
        assert int(expected["tests"][0]["score"]) == 17, expected
        assert [int(r["id"]) for r in expected["matches_alpha"]] == [3], expected
        assert [int(r["id"]) for r in expected["matches_beta"]] == [1], expected
        assert all(logical_state(ip) == expected for ip in nodes), "Replicas differ"
        assert all(locked(ip0, table) == 0 for table in TABLES), "Already frozen"
        tid = status(ip0, "SHOW TABLE pq STATUS LIKE 'tid%'")
        assert int(tid["tid"]) > int(tid["tid_saved"]), f"Fault would not exercise a save: {tid}"

        def read_continuously():
            while not stop.is_set():
                try:
                    if rows(ip0, "CALL PQ('pq','alpha',0 AS docs_json)") != expected["matches_alpha"]:
                        raise RuntimeError("CALL PQ returned different matches")
                    reads.append(time.monotonic())
                except Exception as exc:
                    read_errors.append(str(exc))
                stop.wait(.05)

        reader = threading.Thread(target=read_continuously, daemon=True)
        reader.start()
        wait_for(lambda: len(reads) >= 3, "continuous queries started", seconds=10)

        # Fail a multi-table FREEZE after the RT table was processed. The
        # checkpoint must not be accepted and neither table may remain locked.
        fault = source / "pq" / "pq.meta.new"
        fault.mkdir()
        try:
            try:
                sql(ip0, "FREEZE tests,pq")
            except SQLError as exc:
                if "failed to create" not in str(exc):
                    raise
                print("Injected PQ metadata failure rejected:", exc, flush=True)
            else:
                raise AssertionError("FREEZE incorrectly reported success")
            assert all(locked(ip0, table) == 0 for table in TABLES), "Leaked lock"
            assert logical_state(ip0) == expected, "Fault changed live data"
        finally:
            fault.rmdir()

        # Flush the dirty RT RAM and attributes explicitly; do not trust their
        # return values as evidence of success. The independent restore below
        # checks the actual data including deletes and updated attributes.
        sql(ip0, "FLUSH RAMCHUNK tests")
        sql(ip0, "FLUSH ATTRIBUTES")
        res = sql(ip0, "FREEZE pq,tests")
        assert not res.get("warning"), res
        try:
            assert all(locked(ip0, table) == 1 for table in TABLES), "Incomplete FREEZE"
            assert equal_gtid(nodes) == gtid, "GTID changed under write fence"
            syncfs(fd)
            copy = ROOT / "snapshot"
            copy.mkdir()
            manifest = checkpoint_files(source, copy, res["data"])
            syncfs(fd)
            assert logical_state(ip0) == expected, "Live node changed during copy"
            assert equal_gtid(nodes) == gtid, "GTID changed during copy"

            # Independently open the saved files, with no replay or connection
            # to the replication cluster. Keep the checkpoint copy immutable.
            restore = ROOT / "restore"
            shutil.copytree(copy, restore)
            restored, restore_ip = start_node("restore", restore)
            assert logical_state(restore_ip) == expected, "Restore data differs from acknowledged data"
            assert not status(restore_ip, "SHOW STATUS LIKE 'cluster_checkpoint_%'"), "Restore joined cluster"
            docker("kill", "--signal", "KILL", restored)
            docker("start", restored)
            restore_ip = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                                restored, capture=True)
            wait_for(lambda: sql(restore_ip, "SHOW TABLES") is not None, "restore after process crash")
            assert logical_state(restore_ip) == expected, "Data differs after restore process crash"
            assert equal_gtid(nodes) == gtid, "GTID changed before certification"
            for relative, digest in manifest.items():
                assert hashlib.sha256((copy / relative).read_bytes()).hexdigest() == digest, "Snapshot changed"
        finally:
            sql(ip0, "UNFREEZE pq,tests")

        assert all(locked(ip0, table) == 0 for table in TABLES), "Locks remain after checkpoint"
        wait_for(lambda: len(reads) >= 6, "continued reads", seconds=10)
        stop.set()
        reader.join(timeout=35)
        assert not reader.is_alive() and not read_errors, read_errors
        # Evidence only: a real PVC marker additionally needs the PVC UID,
        # StatefulSet revision, ownership/fence epoch and deletion admission.
        evidence = {
            "gtid": list(gtid), "manifest": manifest,
            "completed_reads": len(reads),
            "max_read_gap_seconds": max(b-a for a,b in zip(reads, reads[1:])),
            "source_container_id": docker("inspect", "--format", "{{.Id}}", node0, capture=True),
            "source_image_id": docker("inspect", "--format", "{{.Image}}", node0, capture=True),
            "scope": "controlled write fence; frozen-file isolated restore; process crash only",
        }
        marker = ROOT / "evidence.json"
        marker.write_text(json.dumps(evidence, indent=2))
        fsync_path(marker)
        fsync_path(ROOT)
        print(marker.read_text(), flush=True)
        if os.environ.get("CHECKPOINT_EVIDENCE"):
            shutil.copyfile(marker, os.environ["CHECKPOINT_EVIDENCE"])
    finally:
        stop.set()
        if reader is not None:
            reader.join(timeout=35)
        os.close(fd)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        for name in NAMES:
            docker("logs", "--tail", "150", name, check=False)
            docker("exec", name, "tail", "-n", "150", "/tmp/searchd.log", check=False)
        raise
    finally:
        for name in reversed(NAMES):
            docker("rm", "-f", name, check=False)
        docker("network", "rm", NETWORK, check=False)
        shutil.rmtree(ROOT)
