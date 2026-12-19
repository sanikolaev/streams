#!/usr/bin/env python3
"""Optimistic post-scale-down checkpoint hypothesis, disposable Docker only.

Crucial ordering: never delete a retired replica until AFTER proving a durable
snapshot on a still-primary survivor. This tests rejection of a write during
the snapshot interval, not a general substitute for a production writer fence.
"""
import importlib.util
import json
import os
from pathlib import Path
import shutil
import threading
import time

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("Only run on disposable GitHub Actions")
spec = importlib.util.spec_from_file_location("fixture", Path(__file__).with_name("verify-frozen-checkpoint.py"))
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)
sql, rows, status = fixture.sql, fixture.rows, fixture.status


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def watermark(ip, size):
    s = status(ip, "SHOW STATUS LIKE 'cluster_checkpoint_%'")
    if (s.get("cluster_checkpoint_status") != "primary" or
            s.get("cluster_checkpoint_node_state") != "synced" or
            s.get("cluster_checkpoint_size") != str(size)):
        return None
    seq = int(s["cluster_checkpoint_state_seqno"])
    if seq < 0 or int(s.get("cluster_checkpoint_last_committed", seq)) != seq:
        return None
    tids = tuple(status(ip, f"SHOW TABLE {t} STATUS LIKE 'tid'")["tid"] for t in fixture.TABLES)
    return s["cluster_checkpoint_state_uuid"], seq, tids


def main():
    fixture.docker("network", "create", fixture.NETWORK)
    source = fixture.ROOT / "node0"
    source.mkdir()
    source_fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    cleanup = []
    stop = threading.Event()
    writer = None
    acked = []
    failed = []
    try:
        n0, ip0 = fixture.start_node("0", source)
        n1, ip1 = fixture.start_node("1", fixture.ROOT / "node1")
        n2, ip2 = fixture.start_node("2", fixture.ROOT / "node2")
        sql(ip0, "CREATE TABLE pq (body text) type='pq'")
        sql(ip0, "CREATE TABLE tests (body text stored, score int, label string)")
        sql(ip0, "INSERT INTO pq(id,query,tags) VALUES(1,'alpha','seed')")
        sql(ip0, "INSERT INTO tests(id,body,score,label) VALUES(1,'alpha',1,'seed')")
        sql(ip0, "CREATE CLUSTER checkpoint")
        sql(ip0, "ALTER CLUSTER checkpoint ADD pq, tests")
        sql(ip1, f"JOIN CLUSTER checkpoint AT '{ip0}:9312'")
        sql(ip2, f"JOIN CLUSTER checkpoint AT '{ip0}:9312'")
        fixture.wait_for(lambda: fixture.equal_gtid([ip0, ip1, ip2]), "all three synchronized")
        before_scale = watermark(ip0, 3)
        require(before_scale is not None, "No initial common watermark")

        def write_to_retiring_replica():
            for i in range(100, 500):
                if stop.is_set():
                    break
                try:
                    sql(ip2, f"INSERT INTO checkpoint:pq(id,query,tags) VALUES({i},'alpha','retiring')")
                    acked.append(i)
                except Exception as exc:
                    failed.append(str(exc))
                    break
                stop.wait(.03)

        writer = threading.Thread(target=write_to_retiring_replica, daemon=True)
        writer.start()
        fixture.wait_for(lambda: len(acked) >= 5, "writer issuing acknowledged writes on highest ordinal")
        # Leave both original PVC directories intact. Graceful departure, not
        # deletion, is crucial to this alternative ordering.
        fixture.docker("stop", "--time", "30", n2)
        stop.set()
        writer.join(timeout=35)
        require(not writer.is_alive(), "Retiring writer did not finish")
        fixture.docker("stop", "--time", "30", n1)
        fixture.wait_for(lambda: watermark(ip0, 1), "survivor primary/synced after graceful departure")
        after_scale = watermark(ip0, 1)
        require(after_scale[0] == before_scale[0] and after_scale[1] >= before_scale[1],
                ("Cluster history changed", before_scale, after_scale))
        expected_ids = {1, *acked}
        pq_ids = {int(r["id"]) for r in fixture.logical_state(ip0)["pq"]}
        require(expected_ids <= pq_ids, ("Missing acknowledged retiring writes", expected_ids - pq_ids))
        print(f"Retiring replica acknowledged {len(acked)} writes; all present on survivor after scale-down", flush=True)

        def candidate(label, race):
            sql(ip0, "FLUSH RAMCHUNK tests")
            sql(ip0, "FLUSH ATTRIBUTES")
            pre = watermark(ip0, 1)
            expected = fixture.logical_state(ip0)
            require(pre and watermark(ip0, 1) == pre, "Source changed before freeze")
            require(all(fixture.locked(ip0, t) == 0 for t in fixture.TABLES), "Already frozen")
            res = sql(ip0, "FREEZE pq,tests")
            path = fixture.ROOT / label
            cleanup.append(path)
            path.mkdir()
            try:
                require(all(fixture.locked(ip0, t) == 1 for t in fixture.TABLES), "Incomplete freeze")
                fixture.syncfs(source_fd)
                manifest = fixture.checkpoint_files(source, path, res["data"])
                fixture.syncfs(source_fd)
                if race:
                    # Inject a successful writer after the durable copy but
                    # before certifying it. FREEZE is not a write fence.
                    sql(ip0, "INSERT INTO checkpoint:pq(id,query,tags) VALUES(800,'alpha','raced-copy')")
                current = watermark(ip0, 1)
                if current != pre or fixture.logical_state(ip0) != expected:
                    print("Candidate rejected: watermark or logical state changed during copy", pre, current, flush=True)
                    return None
                restored = fixture.ROOT / (label + "-restore")
                cleanup.append(restored)
                shutil.copytree(path, restored)
                restore_name, restore_ip = fixture.start_node(label + "-restore", restored)
                require(fixture.logical_state(restore_ip) == expected, "Independent restore differs")
                # Recheck after restore too; a writer can race this longer step.
                if watermark(ip0, 1) != pre or fixture.logical_state(ip0) != expected:
                    print("Candidate rejected: source changed during restore", flush=True)
                    return None
                return {"watermark": pre, "manifest": manifest, "state": expected}
            finally:
                sql(ip0, "UNFREEZE pq,tests")

        bad = candidate("raced", True)
        require(bad is None, "Falsely certified snapshot while a writer changed the source")
        require({1, *acked, 800} <= {int(r["id"]) for r in fixture.logical_state(ip0)["pq"]},
                "Lost write while attempting optimistic checkpoint")
        require(all((fixture.ROOT / name).is_dir() for name in ("node1", "node2")),
                "Retired data removed without proof")
        print("PASS: raced checkpoint rejected; retired data retained, live write retained", flush=True)

        # No explicit gate or write pause. A later naturally quiet interval may
        # yield a valid candidate. Continuous writers may make cleanup starve,
        # but no candidate is accepted without all checks.
        good = candidate("quiet", False)
        require(good is not None, "Could not certify a quiet interval")
        saved = {int(r["id"]) for r in good["state"]["pq"]}
        require(expected_ids | {800} <= saved, "Verified snapshot lacks an acknowledged retired write")
        sql(ip0, "INSERT INTO checkpoint:pq(id,query,tags) VALUES(900,'alpha','after-checkpoint')")
        require(900 not in saved and 900 in {int(r["id"]) for r in fixture.logical_state(ip0)["pq"]},
                "Unexpected checkpoint point-in-time state")
        print("PASS: quiet post-scale snapshot covers acknowledged retired writes; later singleton write remains live", flush=True)
        if os.environ.get("OPTIMISTIC_EVIDENCE"):
            with open(os.environ["OPTIMISTIC_EVIDENCE"], "w") as out:
                json.dump({
                    "retiring_writes_acked": len(acked), "retiring_write_errors": len(failed),
                    "before_scale": before_scale, "after_scale": after_scale,
                    "certified_watermark": good["watermark"], "snapshot_manifest": good["manifest"],
                    "scope": "controlled Docker workload; no PVC deletion; optimistic rejection on raced write",
                }, out, indent=2)
    finally:
        stop.set()
        if writer is not None:
            writer.join(timeout=35)
        os.close(source_fd)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        for name in fixture.NAMES:
            fixture.docker("logs", "--tail", "80", name, check=False)
        raise
    finally:
        for name in reversed(fixture.NAMES):
            fixture.docker("rm", "-f", name, check=False)
        fixture.docker("network", "rm", fixture.NETWORK, check=False)
        shutil.rmtree(fixture.ROOT)
