#!/usr/bin/env python3
"""Acquire/release the non-expiring Streams topology fence (not a data checkpoint).

Never deletes PVCs, modifies replica counts, or grants permission to SQL writers.
The Kubernetes identity must be in the configured checkpoint operators group.
"""
import argparse
import json
import re
import subprocess
import sys
import uuid

ANNOTATION = "manticoresearch.com/checkpoint-epoch"
RETIREMENT = "manticoresearch.com/retirement-observation"
POINTER = "/metadata/annotations/" + ANNOTATION.replace("~", "~0").replace("/", "~1")


def command(args, *cmd):
    prefix = ["kubectl", "--context", args.context, "--namespace", args.namespace,
              "--request-timeout=10s"]
    if args.as_user:
        prefix += ["--as", args.as_user]
        for group in args.as_group:
            prefix += ["--as-group", group]
    return subprocess.run(prefix + list(cmd), text=True, capture_output=True, timeout=15)


def require(result):
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "Kubernetes request failed")
    return json.loads(result.stdout)


def load(args):
    sts = require(command(args, "get", "statefulset", args.statefulset, "-o", "json"))
    if sts["metadata"].get("deletionTimestamp"):
        raise RuntimeError("StatefulSet is being deleted")
    return sts


def patch(args, sts, ops, dry_run=False):
    metadata = sts["metadata"]
    tests = [
        {"op": "test", "path": "/metadata/uid", "value": metadata["uid"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
    ]
    options = ["--dry-run=server"] if dry_run else []
    return command(args, "patch", "statefulset", args.statefulset, "--type=json",
                   "-p", json.dumps(tests + ops), "-o", "json", *options)


def add_epoch(sts, epoch):
    if "annotations" not in sts["metadata"]:
        return {"op": "add", "path": "/metadata/annotations", "value": {ANNOTATION: epoch}}
    return {"op": "add", "path": POINTER, "value": epoch}


def retirement_status(sts):
    """Read a diagnostic observation; even a current one never authorizes cleanup."""
    meta = sts["metadata"]
    raw = meta.get("annotations", {}).get(RETIREMENT)
    if raw is None:
        return {"state": "none", "cleanupAuthorized": False}
    try:
        record = json.loads(raw)
        if (record["version"] != 1 or record["purpose"] != "observation-only"
                or not re.fullmatch(r"[0-9a-f]{32}", record["id"])
                or type(record["generationBefore"]) is not int
                or type(record["from"]) is not int or type(record["to"]) is not int
                or record["from"] != record["to"] + 1 or record["to"] < 1
                or len(record["replicas"]) != record["from"]):
            raise ValueError("malformed observation")
        identities = record["replicas"]
        for ordinal, entry in enumerate(identities):
            pod = f'{meta["name"]}-{ordinal}'
            if (entry["ordinal"] != ordinal or entry["podName"] != pod
                    or entry["claimName"] != "data-" + pod
                    or any(not isinstance(entry[k], str) or not entry[k]
                           for k in ("podUid", "claimUid", "volumeName"))):
                raise ValueError("malformed replica identity")
        for key in ("podUid", "claimUid", "volumeName"):
            if len({e[key] for e in identities}) != len(identities):
                raise ValueError("duplicate replica identity")
    except (ValueError, KeyError, TypeError):
        return {"state": "invalid", "cleanupAuthorized": False}
    current = (record["statefulSetUid"] == meta["uid"]
               and record["generationBefore"] + 1 == meta.get("generation")
               and record["to"] == sts["spec"]["replicas"])
    return {"state": "observed-topology-only" if current else "stale",
            "observation": record, "cleanupAuthorized": False}


def describe(sts):
    return {
        "name": sts["metadata"]["name"],
        "uid": sts["metadata"]["uid"],
        "epoch": sts["metadata"].get("annotations", {}).get(ANNOTATION),
        "replicas": sts["spec"]["replicas"],
        "resourceVersion": sts["metadata"]["resourceVersion"],
        "retirement": retirement_status(sts),
    }


def run(args):
    sts = load(args)
    annotations = sts["metadata"].get("annotations", {})
    if args.action == "status":
        return describe(sts)
    if args.action == "acquire":
        if ANNOTATION in annotations:
            raise RuntimeError("Checkpoint already held: " + json.dumps(describe(sts)))
        # Demonstrate that the configured admission guard actually rejects an
        # invalid epoch on this resource. A successful dry run means installation
        # is absent, not yet active, or does not select this pipeline. Do not
        # pretend a merely cooperative annotation is an admission fence.
        probe = patch(args, sts, [add_epoch(sts, "invalid-epoch")], dry_run=True)
        if probe.returncode == 0 or "checkpoint epoch must be a 32-character" not in probe.stderr:
            raise RuntimeError("Cannot establish checkpoint admission guard: " + probe.stderr.strip())
        # No automatic retry: reread after ambiguous failures or conflicts.
        # Dry-run may take time and status updates can change resourceVersion.
        # A fresh read is safe, but only if the original object is still current.
        original_uid = sts["metadata"]["uid"]
        sts = load(args)
        if sts["metadata"]["uid"] != original_uid or ANNOTATION in sts["metadata"].get("annotations", {}):
            raise RuntimeError("StatefulSet changed or checkpoint acquired concurrently")
        return describe(require(patch(args, sts, [add_epoch(sts, uuid.uuid4().hex)])))
    if not args.epoch or not re.fullmatch(r"[0-9a-f]{32}", args.epoch):
        raise RuntimeError("release requires the exact epoch returned by acquire/status")
    if annotations.get(ANNOTATION) != args.epoch:
        raise RuntimeError("Checkpoint epoch mismatch; refusing to unlock")
    return describe(require(patch(args, sts, [
        {"op": "test", "path": POINTER, "value": args.epoch},
        {"op": "remove", "path": POINTER},
    ])))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--statefulset", required=True)
    parser.add_argument("--as-user")
    parser.add_argument("--as-group", action="append", default=[])
    parser.add_argument("action", choices=("status", "acquire", "release"))
    parser.add_argument("--epoch")
    args = parser.parse_args()
    if args.as_group and not args.as_user:
        parser.error("--as-group requires --as-user")
    try:
        print(json.dumps(run(args), indent=2))
    except (RuntimeError, OSError, subprocess.TimeoutExpired, ValueError, KeyError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
