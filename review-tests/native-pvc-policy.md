# Native StatefulSet PVC retention experiment

This branch is based on fix/master-historical-defects, not Go PR #12.
No generated workload, scaler, or production retention default is changed.

## Disposable CI-only fixtures

* Native Kubernetes v1.32.5 StatefulSet: scale-down, immediate scale-up during pod termination, ordinary restart, rollout, orphan/recreate after invalid replacement, pre-existing unused PVCs, scale to zero.
* Real Manticore-only pipeline fixtures: healthy 3->1 followed by singleton crash-flag recovery, plus negative control with stale ordinal 0 and a newer safe-to-bootstrap ordinal 2. A native-unsafe PASS means **the data-loss hazard was reproduced**, NOT that the policy is safe.
* All test data is synthetic. Namespace / Manticore fixture names are separate from actual pipelines. No production data or cluster is accessed or modified.

## Interpretation

Native whenScaled=Delete delegates the Pod/PVC lifecycle to Kubernetes, eliminating direct scaler DELETEs. It cannot determine whether a Galera replica contains the newest data. No unconditional production enablement: scale-to-zero and unhealthy scale-down require design decisions, and already-unused claims may need separate handling. 
