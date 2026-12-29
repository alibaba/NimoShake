# DynamoDB Streams recovery

Each table has separate read and write request limits, both controlled by
`increase.concurrency`. An open shard releases its slot between calls. There
is one processing pipeline per active shard, so budget memory for shard
buffers and configure `qps.incr` per shard.

The executor advances the checkpoint only after a successful writer result.
A sampled initial record is read inclusively. Subsequent reads resume after
the applied sequence. A child waits for the parent to finish writing and
persist completion. Iterator expiration retries from the current position.
Trimmed data, a missing unfinished shard, or repeated checkpoint failures
stop processing. A checkpoint is a per-shard acknowledgement, not a global
consistency or cutover guarantee.

## Missing parent shards

Before the full copy, NimoShake reads all pages of the stream inventory.
If a child refers to a parent already absent at that point, it saves a
stream-specific `StatusNoNeedProcess` checkpoint for that parent. Only the
initial inventory can establish this boundary.

On resume or discovery, an absent parent must have a completed or
pre-baseline checkpoint. A child checkpoint alone is insufficient. This
applies with and without the journal, including to older checkpoints.
If recovery stops with a retention gap, preserve the checkpoint store and
journal. Restore a verified matching checkpoint set or start a fresh full
copy into an empty target with a separate checkpoint store and journal.
Do not mark a missing parent complete by hand.

## Optional local journal

For a new MongoDB migration with parallel stream capture, set these options
in the existing configuration. Leave `target.db.exist` empty. Use a dedicated
empty target and a separate fresh checkpoint store.

```ini
sync_mode = all
incr_sync_parallel = true
target.type = mongodb
increase.executor.insert_on_dup_update = true
increase.executor.upsert = true
increase.spool = true
increase.persist.dir = /var/lib/nimo-shake/job-01/stream
increase.spool_mb = 256
```

* Journaling is off by default. It requires an absolute, private (0700),
  empty directory on persistent local storage with advisory locking and
  atomic rename. Keep it separate from file checkpoints. Pages contain
  source records in plaintext. Protect the volume and all backups.
* Journal mode overrides the MongoDB URI's write concern on both the target
  and checkpoint clients. It requires majority acknowledgement with
  `j=true` and reads majority-committed state. Use a replica set with a
  durable voting majority for failover. A single node has no redundancy.
  Set `timeoutMS` for the overall operation deadline (default 60 seconds).
* Pages are removed only after the target acknowledges the write and the
  checkpoint is durable. File checkpoints sync the new file, rename it and
  sync the parent directory. On a timeout or unknown outcome, processing
  stops with the page intact. A restart checks the durable position before
  replaying any remaining writes.
* While the full copy runs, the reader saves checksummed pages in order,
  including for children waiting on a parent. Target writes wait for the
  full copy. The per-shard limit defaults to 256 MiB. One final page can
  cross it. At capacity capture pauses until committed pages can be removed.
  Monitor free disk, lag and warnings. An uninterrupted 18-hour capacity
  stall stops the reader. DynamoDB Streams retains events for 24 hours.
  A slow reader, downtime, or an already old backlog can exhaust retention
  earlier. The journal only covers records already captured.
* For incremental restarts, preserve both stores and the original settings,
  including connection URIs. The journal validates a fingerprint of the
  stream ARNs, destination, checkpoint configuration, conversion and filters.
  It replays pending records in order, skipping the committed prefix. MongoDB
  replacements use the source key and upsert. Repeated deletes may match
  zero documents. A crash between target acknowledgement and checkpoint
  persistence can replay a batch. Use a single writer and acknowledged
  writes. Delivery is at least once.
* A journal does not resume an interrupted full scan. If the checkpoint
  cannot resume, retention has expired, or recovery detects corruption,
  preserve the evidence and establish a new baseline in separate stores.
  Never discard pending pages to force a restart. Validate both directions
  before switching applications.

## Offline regression tests

From the `nimo-shake` module directory, run the selected tests only.
They use temporary files, fake stream responses and MongoDB driver mocks.

```sh
NIMO_TEST_REPLICA_URI='' go test -mod=readonly -race -count=1 ./incr-sync ./checkpoint ./writer ./common -run '^Test(Durable|MissingParentOnResume|BaselineParent)'
```

## Optional replica set test

Use only a disposable three-member local replica set named `nimo_test_41`.
The test checks the loopback member addresses, writes to two unique test
databases, and steps down the primary between checkpoint acknowledgement
and journal cleanup. It verifies the data and checkpoint on the new primary
and drops the test databases. Replace the ports with the three advertised
ports. The test skips when `NIMO_TEST_REPLICA_URI` is absent.

```sh
NIMO_TEST_REPLICA_URI='mongodb://127.0.0.1:27021,127.0.0.1:27022,127.0.0.1:27023/?replicaSet=nimo_test_41&w=1' \
  go test -mod=readonly -count=1 -timeout 180s ./incr-sync -run '^TestDurableReplicaFailover$' -v
```
