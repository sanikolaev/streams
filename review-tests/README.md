# PR #12 review reproductions

Test-only branch based on `f3dced78c48ba071ac85443805cdbfd2e8f68753`. No implementation changes; the new checks are expected to fail when the described defects are present.

- **quorum-notready.php**: executes the real pinned auto-replication quorum predicate with a simulated Kubernetes API and a live-primary connection double. A Ready peer is a passing control; a NotReady peer must also prevent forced bootstrap. This reproduces the faulty decision, not an actual destructive split-brain.
- **scaler-pvc-race.php**: invokes the production scale-down method with a simulated successful JSON Patch and then a competing scale-up before PVC cleanup. Checks no deletion targets a wanted replica. No Kubernetes resources are touched.
- **statefulset-recreate.php**: invokes the real immutable-spec migration with a simulated permanent 422 rejection of the replacement. The prior controller must remain present or be restored. No live Kubernetes resources are touched.
- **pr12_review_scaler_test.go**: runs the real Kafka group snapshot code against kfake with three members and two partitions, sends the actual Go worker report, and runs the PHP decision with the corresponding Kubernetes and throughput state. Checks that a fourth worker is not requested. Opt-in via `STREAMS_PR12_REVIEW=1`.
- **review-drain-on-pod-delete.sh**: creates a fresh pod from the tested cluster's pipeline containers, with separate Kafka topics, real Manticore/Go worker images and original Manticore lifecycle hooks. A native sidecar delays the second CALL PQ by 10s. After a passing first-batch control, deletes the pod during the second query, then checks durable input and output offsets, with no replacement worker to hide replay. Run only in the disposable CI environment.

The independent PHP and scaler-capacity jobs do not block the existing baseline checks or image builds. The quorum test needs the built Manticore image, and the pod deletion test needs the Kubernetes integration cluster. A red check must contain its `REGRESSION:` marker; a setup failure (missing prerequisites, API fixture timeout, etc.) is not a reproduction.

The review checks are intentionally red on the affected revision. Inspect the individual job logs (and the drain step in the Kubernetes integration job) rather than treating the overall status as proof of every regression.
