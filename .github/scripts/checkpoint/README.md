# Verified checkpoint experiment (research only)

This fixture uses the successful CI-built core metadata fix from
sanikolaev/manticoresearch#4, run 50424634348. It uses three disposable
Docker replicas on one runner, not the live Streams cluster. No changes to
production Streams behavior, core Manticore, or PVC deletion are included.

The only test writer stops after acknowledged writes to ordinal 2.
Confirm all three replicas have the same primary/synced state and GTID
and the same logical contents. Keep serving CALL PQ on ordinal 0.
Inject a PQ metadata file open failure during FREEZE; require an error,
no leaked locks, and unchanged logical contents. Then flush/freeze both
tables, copy the exact frozen file list, sync the filesystem, and restore
the copy in an isolated Manticore process with no cluster or binlog.
Compare PQ rules, tags, filters, matches, RT rows/attributes, deleted
rows and schemas against the original acknowledged state. Kill and
restart the restore process and compare again. Unfreeze and check the
continuous reader results. Record evidence only after successful checks.

This is a bounded test of the disk snapshot, not a proof of full
durability or permission to delete data. No real write fence, Kubernetes
PVC UID/revision/epoch, admission race, cold volume reattachment, storage
device faults or power-cut tests are implemented here. The test's
copy is deliberately separate from the original node files. Do not
interpret matching Galera status alone as a proof of persisted data.
An independently validated next phase must combine these checks with
the Kubernetes fence before any automatic cleanup.

The workflow downloads the exact test-kit artifact. If cross-repository
Actions artifact access is denied, it needs a read-only Actions token
for the core fork or a same-repository artifact runner; it must not silently
test a different Manticore binary. The artifact is subject to retention.
