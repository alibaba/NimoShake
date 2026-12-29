# Resume a full copy after interruption

Use this opt-in path with **frozen DynamoDB tables**, a dedicated empty
MongoDB replica set database, and a private local directory on Linux or macOS.
Keep all application writers off the target and all source writes stopped until
verification finishes, including during downtime. Scan does not provide a
point-in-time snapshot across pages. This mode does not capture Streams.

Set the following entries in the existing configuration. Pick a new database
and state directory for each job. Replace the two table names with your exact
selection. Both filter settings below are empty to copy every row.

~~~ini
id = orders_copy
sync_mode = full
sync_schema_only = false
incr_sync_parallel = false
filter.collection.white = orders;customers
filter.collection.black =
target.type = mongodb
target.mongodb.type = replica
target.db.exist =
convert.type = mchange
convert._id = pre
full.executor.insert_on_dup_update = true
full.resume = true
full.resume.dir = /var/lib/nimo/orders_copy
full.read.concurrency = 4
full.document.concurrency = 2
full.read.filter_expression =
full.read.filter_attributevalues =
~~~

Run `./nimo-shake -conf=nimo-shake.conf` as usual. Leave both `full.resume`
and `full.resume.dir` unset for the ordinary pipeline.

- The first run requires an empty database, explicit table names, an empty
  state directory and access to describe each active source table, create
  collections and indexes, list collection UUIDs, and write with
  `{w: "majority", j: true}`. Use a local filesystem supporting exclusive locks,
  atomic rename and fsync. Protect the directory (0700) and its contents.
  Segment files include source keys. A directory lock only coordinates
  processes using the same directory.
- Tables run sequentially. Each has `full.read.concurrency` parallel Scan
  segments with at most `full.document.concurrency` active workers.
  Reads use strong consistency and may cost more than eventual reads.
  Each worker writes ordered replacement upserts by the full mapped primary
  key. The worker saves the continuation key only after MongoDB acknowledges
  every batch with majority journaling. A write concern error leaves the cursor
  unchanged even if some writes took effect. Restarting replays the entire page.
  Empty filtered pages also advance when a continuation key exists.
  Progress is logged per segment.
  This path does not launch the ordinary HTTP progress server.
- Restart the same binary with the original configuration and state directory.
  The job checks the conversion format, source table identities, target
  collection UUIDs, table names, segment count, key mapping, row filter and
  connection settings. It rejects completed jobs, unexpected collections
  and incomplete or corrupt state.
  Never edit, restore or truncate the target independently of the state.
  Collection UUIDs cannot detect in-place document changes.
- If interrupted during initialization before `scan.json` was committed,
  use another empty target database and fresh directory. Investigate failed
  recovery checks before starting a new copy. The resume path never drops
  existing collections or resets incremental checkpoints.

The `mchange-exact-v1` format preserves numeric values in non-key fields as
well as keys. A manifest without this format may include completed pages
with rounded numbers. The engine refuses these manifests before connecting
to either database. Start a fresh copy with an empty destination database
and a new `full.resume.dir`. Keep the previous target and state together.

Use a nonempty `convert._id` prefix when source items contain `_id`.
Unsupported selector names, field collisions and lossy floating-point key
conversions stop the copy. Check payload types and compare all selected rows
in both directions before using the destination.
