# Historical control for Streams PR #12

This tests-only branch is based on upstream master `fe9ffe62f4039a3fc8f76c55e994f8fc406e06b1` (Java worker), which is also the base of PR #12. Compare to sanikolaev/streams#1 (Go worker; original review revision `f3dced78c48ba071ac85443805cdbfd2e8f68753`).

- Run the same three PHP reproductions verbatim against master code and pinned image dependency (quorum, concurrent PVC deletion, failed StatefulSet recreation).
- Exercise the same 3-member / 2-partition / 20-record scaling scenario with the Java Admin API and ScalingMetrics, capture actual legacy report fields and execute the same PHP decision. Only the Kafka API and HTTP request transport are mocked. Java's process-based readiness does not require a partition assignment.
- Run the same real pod deletion scenario with the Java images and original lifecycle hooks. Adapt the legacy batch-size and inactivity settings to keep a one-record batch, and wait for Kafka assignment before publishing the control record (the Java readiness probe is process-only). Keep the same 10-second PQ delay and 30-second grace period.

Only failures containing REGRESSION: are evidence of the same defect. Setup errors are not. No production code changed.
