# Starting and restarting a migration

Use a dedicated destination database and a separate checkpoint store for
each job. Keep other writers and schema changes off the destination. Run
only one instance per job. These checks do not provide a distributed lock.

## Scope

Leave both table lists blank for all tables, or choose one list.

~~~ini
filter.collection.white = orders;customers
filter.collection.black =
target.db.exist =
~~~

To exclude tables, leave the white list blank and set the black list
instead. The migration resolves names against the source before copying.
Missing names, duplicates, empty entries and an empty final selection stop
the run. Tables added later do not join the running job. The sample row
filter is now commented out. Supply the expression and its values only
when a subset of rows is intended.

## Existing data

* An empty `target.db.exist` refuses to replace a selected MongoDB collection.
  Use an empty target for a new copy. Renaming remains an explicit option.
* A destructive run needs both `target.db.exist = drop` and the command-line
  argument `-allow-drop=<id>` matching the job ID exactly on that invocation.
  Review the table selection and back up the data first.
* The engine rejects reserved MongoDB database names and refuses to use
  the destination name as its MongoDB checkpoint database.
* Startup logs include only the job ID, mode and target type in the
  configuration summary. Debug mode no longer requests SDK HTTP body dumps.
  Treat logs as sensitive. Record-level diagnostics can still contain data.

## Upgrades and recovery

In `sync_mode = all`, a fresh run requires an empty checkpoint directory
or database. The engine no longer clears a nonempty store on a failed resume.
The recorded scope binds a completed full copy to the table streams,
conversion settings, row filter and MongoDB collection UUIDs. Grant access
to list collection specifications. The marker is stored in the checkpoint
status collection or in the file `.nimo-scope`.

Resume uses `DescribeTable.LatestStreamArn` for each selected table.
Retained disabled streams do not affect the choice. If the active ARN
has changed since the copy, preserve the existing target and checkpoints
and start a fresh copy with a new target and checkpoint store.

Earlier releases lack this marker. Do not switch binaries midway through
an existing job. Preserve the old binary, data and checkpoints together.
If the scope cannot be verified, plan a separate fresh copy into a new
destination with its own empty store. Do not remove individual checkpoint
files or fabricate a marker. A successful identity check does not guarantee
that the source retained all unread events.
