# Checkpoint topology guard (experimental, phase 1)

This is a **topology-only** fence, not a data checkpoint or PVC cleanup tool.
It is off by default. It neither stops SQL writes nor deletes PVCs. The
ordinary Streams scaler still retains removed data claims.

Enable only for specific existing stream IDs in an isolated test installation on
Kubernetes 1.30+ with ValidatingAdmissionPolicy enabled. The Helm identity
must be able to manage cluster-scoped admission policies and bindings.

    checkpointGuard:
      enabled: true
      pipelineIds: [42]

The selected StatefulSet names are RELEASE-m<ID>-pipeline. The names (not
labels) protect also old data claims with missing labels. While enabled:

- StatefulSet, client/replication Service and PVC deletes, and native Delete
  retention policies are denied for selected pipelines, including when the topology
  fence is not held. The pre-delete Helm hook refuses uninstall while enabled.
  The UI stops on rejected deletion rather than removing services or shared settings.
- The /scale subresource is denied because it cannot check the StatefulSet's
  annotation. Unlocked normal scaler changes use the existing full-object
  resourceVersion compare-and-swap patch.
- Only a caller in the configured checkpoint operators group can acquire or
  release the epoch annotation. While it is present, full StatefulSet updates
  from other callers, spec changes even by the operator, and StatefulSet
  deletion are denied. The status subresource and normal controller reconciliation
  remain available. There is no expiration or automatic takeover after failure.
- The scaler returns a hold decision without attempting a change, and its
  existing CAS protects requests that raced the epoch acquisition.

Configure an authenticated identity in group
streams-checkpoint-operators:<namespace>:<release>. The chart creates a Role
limited to get/patch on the named StatefulSets and a binding to that group.
It creates no privileged service account or deletion credentials. For CI,
a cluster administrator can impersonate a test user and member of this group.

Run with an explicit kubeconfig context, namespace and StatefulSet:

    python3 backup/checkpoint-topology.py --context MY_TEST_CONTEXT \
      --namespace streams --statefulset streams-m42-pipeline acquire

The command tests the admission policy with an intentionally invalid server-side
dry run before acquisition. It prints the exact UID and epoch on success.
If the response is lost, use the same command arguments with status; never
blindly clear the annotation or start another transaction. To release, use
release --epoch <32-character-epoch> after confirming the previous owner has
stopped, no destructive operation is in flight, and PVCs have not been removed.
The release is a UID/resourceVersion/epoch-conditional JSON patch.

The guard is intentionally restrictive: the UI cannot redeploy/remove a held
pipeline, and the selected claims cannot be deleted even on a normal uninstall.
Before disabling the feature, changing its selected pipeline IDs, removing
policies, or uninstalling the chart, first release all held epochs after
verifying the above conditions. Do not disable the binding to force recovery.
Unselected pipelines and default installations keep their existing behavior.

## Limitations / next work

This is not a security boundary against a malicious Kubernetes cluster
administrator or someone who can modify admission policies, RBAC, storage
directly or execute arbitrary commands in database pods. It does not stop
pod eviction/restart, nor modifications to shared configmaps. The final
checkpoint must bind and revalidate those identities and generations.

The current Java worker processes PQ reads and writes metrics in a different
database. However, UI rule updates, the rules checker (TRUNCATE/INSERT of tests),
startup ALTER/replication, the backup script and external clients accessing SQL
or HTTP can all modify Manticore state independently of scaling. The topology
guard does NOT drain or fence these operations. In particular, UI's existing
MySQL advisory lock is not taken by the rules checker or external SQL clients.
The Manticore runtime base also needs the tested PQ persistence fix. Automatic
PVC cleanup MUST remain disabled until a real write/DDL fence, durable
independently restored checkpoint, and UID-conditional deletion authorization
are integrated and tested against the actual Streams deployment.


## Phase 2: diagnostic retirement observation (opt-in)

Set `checkpointGuard.recordRetirementObservations: true` alongside the enabled
guard and explicit pipeline IDs to test the actual scaler's retirement journal.
Ordinary one-step scale-down captures the live StatefulSet UID/generation and
all expected pod/PVC UIDs and bound volume names; the scaler writes the
observation annotation in the same resourceVersion CAS as the replica change.
An incomplete identity snapshot prevents that experimental scale-down.
There is no change to ordinary installations. A subsequent scaler topology
change removes or replaces the record. `checkpoint-topology.py status` reports
whether its original StatefulSet UID, replica count and next generation still
match. It explicitly returns `cleanupAuthorized: false`, even after restart.

This is deliberately **not** a durable exclusive retirement operation yet.
The pod/PVC reads are not atomic with the StatefulSet CAS, another actor may
change metadata, and it records neither replication history nor a restored
checkpoint. A later topology change invalidates the record even if the replica
count returns to its original value. Never treat this diagnostic data as
authorization for deleting a claim. All guard PVC deletion prohibitions remain
in force; the option is off by default. A standalone, tested reconciler and
complete durable proof are required before any cleanup can be enabled.
