#!/usr/bin/env python3
"""Paired synthetic write/read baseline on a disposable local-Docker CI runner."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import shutil
import statistics
import threading
import time

if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("BINLOG_BENCH_DISPOSABLE") != "1":
    raise SystemExit("Only for the disposable benchmark CI runner")

spec = importlib.util.spec_from_file_location("fixture", Path(__file__).with_name("verify-frozen-checkpoint.py"))
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)
sql, rows = fixture.sql, fixture.rows


def percentiles(samples):
    ordered = sorted(samples)
    if not ordered:
        raise AssertionError("No latency observations")
    return {
        "count": len(samples),
        "p50_ms": statistics.median(samples) * 1000,
        "p95_ms": ordered[min(len(ordered) - 1, int(.95 * len(ordered)))] * 1000,
    }


def run_case(mode, topology, repeat):
    names = []
    stop = threading.Event()
    reader = None
    read_times, errors = [], []
    label = f"r{repeat}-f{mode}"
    try:
        nodes = []
        for i in range(topology):
            name, ip = fixture.start_node(f"{label}-{i}", fixture.ROOT / f"{label}-{i}", binlog_flush=mode)
            names.append(name)
            nodes.append(ip)
        primary, writer = nodes[0], nodes[-1]
        sql(primary, "CREATE TABLE pq (body text) type='pq'")
        sql(primary, "CREATE TABLE tests (body text stored, score int, label string)")
        sql(primary, "INSERT INTO pq(id,query,tags) VALUES(1,'onlyseed','seed')")
        sql(primary, "INSERT INTO tests(id,body,score,label) VALUES(1,'seed',1,'seed')")
        prefix = ""
        if topology == 3:
            sql(primary, "CREATE CLUSTER checkpoint")
            sql(primary, "ALTER CLUSTER checkpoint ADD pq, tests")
            for ip in nodes[1:]:
                sql(ip, f"JOIN CLUSTER checkpoint AT '{primary}:9312'")
            fixture.wait_for(lambda: fixture.equal_gtid(nodes), "benchmark replicas synchronized")
            prefix = "checkpoint:"
        expected_match = rows(primary, "CALL PQ('pq','onlyseed',0 AS docs_json)")
        assert [int(r["id"]) for r in expected_match] == [1], expected_match

        def read_continuously():
            while not stop.is_set():
                try:
                    begin = time.perf_counter()
                    result = rows(primary, "CALL PQ('pq','onlyseed',0 AS docs_json)")
                    if result != expected_match:
                        raise AssertionError(f"Unexpected match: {result}")
                    read_times.append(time.perf_counter() - begin)
                except Exception as exc:
                    errors.append(str(exc))
                    stop.set()
                    break
                stop.wait(.02)

        def write_pair(first, count, timings):
            pqvalues = ",".join(f"({i},'term{i}','bench')" for i in range(first, first+count))
            rtvalues = ",".join(f"({i},'term{i}',{i},'bench')" for i in range(first, first+count))
            for kind, statement in [
                ("pq", f"INSERT INTO {prefix}pq(id,query,tags) VALUES {pqvalues}"),
                ("rt", f"INSERT INTO {prefix}tests(id,body,score,label) VALUES {rtvalues}"),
            ]:
                start = time.perf_counter()
                sql(writer, statement)
                timings[kind].append(time.perf_counter() - start)

        reader = threading.Thread(target=read_continuously, daemon=True)
        reader.start()
        fixture.wait_for(lambda: len(read_times) >= 3, "live PQ reader")
        # Identical untimed warmup for each fresh independent case.
        warm = {"pq": [], "rt": []}
        for i in range(2, 22):
            write_pair(i, 1, warm)
        batches = []
        next_id = 22
        for size, pairs in ((1, 300), (16, 100)):
            timings = {"pq": [], "rt": []}
            begin = time.perf_counter()
            for _ in range(pairs):
                if errors:
                    raise AssertionError(errors)
                write_pair(next_id, size, timings)
                next_id += size
            wall = time.perf_counter() - begin
            batches.append({
                "batch_size": size, "pairs": pairs, "wall_seconds": wall,
                "acknowledged_rows_per_second": pairs * size * 2 / wall,
                "pq_statement_latency": percentiles(timings["pq"]),
                "rt_statement_latency": percentiles(timings["rt"]),
            })
        stop.set()
        reader.join(timeout=35)
        assert not reader.is_alive() and not errors, errors
        if topology == 3:
            fixture.wait_for(lambda: fixture.equal_gtid(nodes), "all benchmark writes replicated")
        # Check every acknowledged ID on every replica, not just number of requests.
        expected = list(range(1, next_id))
        for ip in nodes:
            for table in ("pq", "tests"):
                actual = [int(r["id"]) for r in rows(ip, f"SELECT id FROM {table} ORDER BY id ASC LIMIT 3000 OPTION max_matches=3000")]
                assert actual == expected, (table, len(actual), len(expected))
        output = {
            "mode": mode, "topology": topology, "repeat": repeat, "batches": batches,
            "live_pq_latency": percentiles(read_times), "verified_ids_per_table": len(expected),
        }
        print(json.dumps(output), flush=True)
        return output
    finally:
        stop.set()
        if reader is not None:
            reader.join(timeout=35)
        for name in reversed(names):
            fixture.docker("rm", "-f", name, check=False)
            fixture.NAMES.remove(name)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topology", type=int, required=True, choices=(1, 3))
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    fixture.docker("network", "create", fixture.NETWORK)
    results = []
    try:
        # Alternate order to reduce systematic warm-cache and runner drift bias.
        for repeat, modes in enumerate(((1, 2), (2, 1), (1, 2)), 1):
            for mode in modes:
                results.append(run_case(mode, args.topology, repeat))
        summary = {}
        for mode in (1, 2):
            runs = [r for r in results if r["mode"] == mode]
            summary[str(mode)] = {
                str(size): {
                    "median_rows_per_second": statistics.median(
                        b["acknowledged_rows_per_second"] for r in runs for b in r["batches"] if b["batch_size"] == size),
                    "median_pq_p95_ms": statistics.median(
                        b["pq_statement_latency"]["p95_ms"] for r in runs for b in r["batches"] if b["batch_size"] == size),
                    "median_rt_p95_ms": statistics.median(
                        b["rt_statement_latency"]["p95_ms"] for r in runs for b in r["batches"] if b["batch_size"] == size),
                } for size in (1, 16)
            }
            summary[str(mode)]["median_live_pq_p95_ms"] = statistics.median(r["live_pq_latency"]["p95_ms"] for r in runs)
        evidence = {
            "scope": "synthetic Docker/local bind mount; no OS/power-loss or production CSI durability claim",
            "topology": args.topology, "cases": results, "summary": summary,
        }
        args.output.write_text(json.dumps(evidence, indent=2))
        print(json.dumps(summary, indent=2), flush=True)
    finally:
        for name in reversed(fixture.NAMES):
            fixture.docker("rm", "-f", name, check=False)
        fixture.docker("network", "rm", fixture.NETWORK, check=False)
        shutil.rmtree(fixture.ROOT)


if __name__ == "__main__":
    main()
