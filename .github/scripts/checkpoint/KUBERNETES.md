# Kubernetes checkpoint and PVC recovery research

This integration test builds on the Docker-only verified snapshot experiment
in #6 and the Kubernetes admission experiments in #5. It runs solely on
a fresh single-node K3s CI runner using real StatefulSet local-path PVCs.
No production code or cluster is changed. It uses the exact initial
Manticore PQ metadata fix artifact from successful run 50424634348.

## Protocol exercised

1. Keep native StatefulSet retention set to Retain. Deny PVC deletion by
   default. Use a dedicated cleanup identity; a separate scaler identity
   can change desired replicas only when no cleanup epoch is held, via
   full-object updates. The scale subresource is deliberately disabled.
2. Exercise an actual scale-down racing a stale resourceVersion lock
   acquisition. The lock acquisition must fail, and scaling back up must
   reuse the original PVCs.
3. Create a three-node replication cluster, write final changes on ordinal
   2, stop the single test writer, and compare the GTID and logical state
   of both tables on all three nodes. Acquire an exclusive StatefulSet
   epoch. Run continuous CALL PQ while preparing the checkpoint.
4. Inject a PQ metadata open error. Require failed FREEZE and no leaked
   table locks; no PVC deletion is approved without a verified marker.
   Then freeze, sync, copy exactly the listed files to a directory inside
   the real ordinal-0 PVC, and open a separate writable copy in an isolated
   K3s Pod (no binlog or replication metadata). Certify only if all logical
   data and matching behavior agree. Persist the marker by fsync/rename,
   bound to StatefulSet UID/revision, source PVC and container identity,
   retired PVC UIDs, epoch, GTID and manifest.
5. Reject deliberately corrupted snapshot contents and an old marker after
   an actual source-container SIGKILL/restart, even if the data recovers
   from peers. Re-certify under a new epoch.
6. Scale down with the trusted cleanup identity while a competing scaler
   repeatedly attempts full-object and /scale updates. Require the same
   source GTID and logical state, no retired pods, and unchanged claim UIDs.
   Reject a wrong UID delete precondition. Delete only individually approved
   retired claims with UID and resourceVersion preconditions.
7. SIGKILL the cleanup subprocess before deletion and after one deletion.
   The durable marker and epoch survive. No unexpected claims may disappear.
   Simulate a disconnected coordinator after the first deletion, and require
   it to fail closed without further deleting claims or releasing the fence.
   Resume idempotently and verify exactly the retired PVCs, their PV objects,
   and the local-path storage directories are gone. Keep CALL PQ running on
   ordinal 0 during recertification, scale-down, and automatic cleanup.
8. Cold stop and start ordinal 0 using the same PVC and a verified Galera
   safe-to-bootstrap flag (never edit grastate.dat). Verify same GTID/data.
   Then crash the singleton, stop it, quarantine the active files and restore
   the verified snapshot on that same PVC with no old cluster membership.
   Recreate the cluster in this isolated recovery scenario, unlock scale,
   and scale to three. Verify new peer PVC UIDs and complete data on all nodes.
   Write new records and rules on ordinal 2 and verify all replicas, including
   the percolate result, to demonstrate normal service resumes.

## Limitations and deployment conditions

This is a test coordinator, not a production-ready operator. It uses
the runner's trusted local-path filesystem, impersonated test service
accounts, and a single known writer that stops. A real production controller
needs an externally enforceable write/DDL fence across all writers, tightly
restricted cleanup and admission configuration permissions, leader election
(and recovery of locks without overlapping coordinators), durable marker and
snapshot identity on the actual storage, termination/quorum checks and
auditable recovery. The admission policy restricts DELETE to the trusted
cleanup identity and UID approval; it does not independently validate the
cross-resource GTID/files or fence epoch. Only the coordinator does that.
The test requires Retain plus explicit coordinated deletion, not Kubernetes
native whenScaled=Delete. Recreating the cluster in the last fault scenario
intentionally changes cluster UUID/history; it is not normal failover or an
automatic production decision. The copy resides on the same PVC and therefore
does not protect against loss/corruption of the entire volume. No multi-node
Kubernetes failure, underlying storage/CSI portability, power-cut/fsync
ordering, partitioned control plane, or crash midway through the offline
restore is proven. Real data is never deleted by this experiment.
