# Master fixes for historical defects

This draft adds fixes and regression coverage on the Java worker master baseline, based on sanikolaev/streams#2. Compare the original failures in its CI (same revision without production changes).

- Quorum: check all pod IPs and explicit peer cluster state, not worker readiness. Refuse bootstrap on empty, incomplete or unreachable peer state.
- PVC: retain the removed ordinal's claim rather than issuing a cross-object DELETE after a StatefulSet patch. Kubernetes cannot atomically predicate a PVC DELETE on another object's replica count. This intentionally restores safe retention behavior; manual stale-claim cleanup may be needed before automatic singleton recovery.
- StatefulSet migration: conditional orphan deletion with original UID/resourceVersion, restore the previous manifest on failure, report migration failure to Helm. Rollback failure is reported explicitly; cannot guarantee recovery if the API is unavailable or rejects the old manifest too.
- Capacity: report the number of input partitions from the legacy Java admin snapshot. Do not scale up at/above that count, or if the count is unknown. Older workers can still tune batches and scale down; upgrading the Go branch later requires it to report the new field too.
- Pod drain: shared emptyDir flag and bounded Manticore preStop wait; JVM receives SIGTERM directly, stops taking new batch work, waits for the current processing and commit (up to 20 seconds). Not a guarantee beyond the grace budget; uncommitted data may replay.

The separate review jobs and full master baseline CI must pass.
