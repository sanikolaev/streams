#!/usr/bin/env python3
"""Disposable native write-fence capability probe; no production connection."""
import json
import os
import select
import subprocess
import time
import urllib.error
import urllib.request
import uuid

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("Only run on disposable GitHub Actions")
NAME = "checkpoint-write-fence-" + uuid.uuid4().hex[:10]
IMAGE = "test-kit-light:img"
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
EVIDENCE = {}


def docker(*args, check=True, capture=True):
    return subprocess.run(["docker", *args], check=check, text=True, capture_output=capture, timeout=90)


def mysql(port, statement, check=True):
    return docker("exec", NAME, "mysql", "--ssl-mode=DISABLED", "-h127.0.0.1",
                  "-P" + str(port), "--connect-timeout=3", "--skip-table", "--batch", "--raw", "--skip-column-names", "-e",
                  statement, check=check)


def http(port, path, body, content="application/json"):
    request = urllib.request.Request(f"http://{IP}:{port}{path}",
                                    data=body.encode(), headers={"Content-Type": content})
    try:
        with OPENER.open(request, timeout=10) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def has_error(result):
    status, body = result
    if status >= 400:
        return True
    if isinstance(body, list):
        return any(isinstance(row, dict) and row.get("error") for row in body)
    return bool(body.get("error"))


def count(table, doc_id):
    return int(mysql(19310, f"SELECT count(*) FROM {table} WHERE id={doc_id}").stdout.strip())


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def evidence(name, result):
    print(json.dumps({"scenario": name, "result": result}), flush=True)
    EVIDENCE[name] = result


def read_marker(proc, marker):
    proc.stdin.write(f"SELECT {marker};\n")
    proc.stdin.flush()
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        ready, _, _ = select.select([proc.stdout], [], [], 1)
        if ready:
            line = proc.stdout.readline().strip()
            if not line and proc.poll() is not None:
                break
            if line == str(marker):
                return
    raise RuntimeError(f"Persistent ordinary connection did not return marker {marker}")


def main():
    global IP
    command = """set -eu
ip=$(hostname -i)
cat >/tmp/fence.conf <<EOF
searchd {
  listen = 9306:mysql41
  listen = 9308:http
  listen = 19306:mysql_readonly
  listen = 19308:http_readonly
  listen = 19307:mysql_vip_readonly
  listen = 19309:http_vip_readonly
  listen = 19310:mysql_vip
  listen = $ip:9312
  listen = $ip:9315-9325:replication
  data_dir = /var/lib/manticore
  log = /tmp/searchd.log
  pid_file = /tmp/searchd.pid
  binlog_flush = 1
  watchdog = 0
}
EOF
exec searchd --nodetach --config /tmp/fence.conf
"""
    docker("run", "-d", "--name", NAME, "--user", "0", "-e",
           "MANTICORE_NO_BUDDY=1", "--entrypoint", "/bin/sh", IMAGE, "-c", command)
    IP = docker("inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", NAME).stdout.strip()
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if mysql(19310, "SHOW TABLES", check=False).returncode == 0:
            break
        time.sleep(.5)
    else:
        raise RuntimeError("Manticore did not start")
    mysql(19310, "CREATE TABLE pq (body text) type='pq'; CREATE TABLE tests (body text stored, score int);"
                 "INSERT INTO pq(id, query) VALUES (1,'alpha'); INSERT INTO tests(id,body,score) VALUES(1,'alpha',1)")
    # A real read-only listener is usable for the Java worker's read API.
    reads = http(19308, "/cli_json", "CALL PQ('pq','alpha',0 AS docs_json)", "text/plain")
    require(not has_error(reads) and '"id": 1' in json.dumps(reads), reads)
    evidence("readonly HTTP CALL PQ", "success")
    for query in ["INSERT INTO pq(id,query) VALUES(89,'alpha')",
                  "TRUNCATE TABLE tests", "DROP TABLE tests", "SET ro=0"]:
        r = http(19308, "/sql?mode=raw", query, "text/plain")
        require(has_error(r), ("Unexpected success on ordinary readonly listener", query, r))
    require(count("pq", 89) == 0 and count("tests", 1) == 1, "Readonly SQL changed state")
    evidence("readonly HTTP SQL mutation/DDL/SET ro=0", "all rejected")
    r = http(19308, "/insert", json.dumps({"table": "tests", "id": 89, "doc": {"body": "alpha", "score": 1}}))
    require(has_error(r) and count("tests", 89) == 0, r)
    evidence("readonly HTTP JSON RT insert", "rejected")
    # Direct percolate JSON uses a different implementation from SQL.
    # Validate the request shape on the writable port, then compare actual rows.
    def pq_put(port, doc_id):
        return http(port, f"/pq/pq/doc/{doc_id}?refresh=1", json.dumps({"query": {"ql": "alpha"}}))
    control = pq_put(9308, 90)
    require(not has_error(control) and count("pq", 90) == 1, ("bad positive control", control))
    r = pq_put(19308, 91)
    evidence("ordinary readonly direct PQ JSON insert", {"returned_error": has_error(r), "row_inserted": count("pq", 91) == 1})
    remove = http(19308, "/pq/pq/_delete_by_query", json.dumps({"id": [90]}))
    evidence("ordinary readonly direct PQ JSON delete", {"returned_error": has_error(remove), "row_deleted": count("pq", 90) == 0})
    mysql(19310, "CREATE CLUSTER checkpoint; ALTER CLUSTER checkpoint ADD pq, tests")
    lock = mysql(19310, "LOCK TABLES pq READ, tests READ", check=False)
    require(lock.returncode != 0, ("LOCK TABLES accepted clustered tables", lock.stdout, lock.stderr))
    evidence("LOCK TABLES READ on replicated tables", {"rejected": True, "error": lock.stderr.strip()})
    # Maintenance only rejects new ordinary connections.
    p = subprocess.Popen(["docker", "exec", "-i", NAME, "mysql", "--ssl-mode=DISABLED",
                          "-h127.0.0.1", "-P9306", "--connect-timeout=3", "--skip-table", "--batch", "--raw", "--skip-column-names",
                          "--unbuffered"], text=True, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        read_marker(p, 12345)
        mysql(19310, "SET GLOBAL maintenance=1")
        fresh = mysql(9306, "SELECT 1", check=False)
        require(fresh.returncode != 0, "Maintenance admitted a new ordinary connection")
        p.stdin.write("INSERT INTO checkpoint:pq(id,query) VALUES(92,'alpha');\n")
        read_marker(p, 12346)
        require(count("pq", 92) == 1, "Existing ordinary connection did not write")
        evidence("maintenance with existing ordinary SQL writer", "write acknowledged; new connection refused")
        vip = mysql(19307, "SHOW VARIABLES LIKE 'session_read_only'; SET ro=0;"
                            "INSERT INTO checkpoint:pq(id,query) VALUES(93,'alpha')")
        require(count("pq", 93) == 1, vip)
        evidence("VIP readonly SQL session can opt out", "write acknowledged after SET ro=0")
        reads = http(19309, "/cli_json", "CALL PQ('pq','alpha',0 AS docs_json)", "text/plain")
        require(not has_error(reads) and '"id": 92' in json.dumps(reads), reads)
        evidence("VIP readonly HTTP CALL PQ during maintenance", "success")
    finally:
        mysql(19310, "SET GLOBAL maintenance=0", check=False)
        if p.stdin and not p.stdin.closed:
            p.stdin.close()
        p.wait(timeout=15)
    if os.environ.get("CHECKPOINT_FENCE_EVIDENCE"):
        with open(os.environ["CHECKPOINT_FENCE_EVIDENCE"], "w") as out:
            json.dump(EVIDENCE, out, indent=2)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        docker("exec", NAME, "tail", "-n", "120", "/tmp/searchd.log", check=False, capture=False)
        raise
    finally:
        docker("rm", "-f", NAME, check=False)
