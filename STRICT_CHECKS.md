# Strict migration checks

Run `nimo-full-check strict` to verify explicit DynamoDB tables against
MongoDB collections with the same names. This read-only command checks
both directions without sampling. It supports the `mchange` layout.

Before the final check, freeze writes on both sides and let migration
writes drain. Keep the tables, indexes and streams stable. Strong reads
do not give a shared snapshot across requests. A clean result cannot
prove that all writers are stopped, that the change stream has caught
up or that a rollback will retain new target writes.

## Run

Provide `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`
(if applicable) and `MONGODB_URI` in the process environment. The command
also accepts the original connection flags. Avoid exposing credentials
in shell history or process listings.

~~~~sh
./nimo-full-check strict --sourceRegion=us-east-1 -i orders_target \
  --filterCollectionWhite='orders;customers' --convertId=pre
~~~~

Use the actual database, table list and top-level `_id` prefix from the
migration. Omit `--convertId` when no prefix was used. Empty or duplicate
names fail validation. Only listed tables are checked.

For a filtered copy, pass the same native Scan expression and bindings.
For example, append these arguments to the command above.

~~~~sh
--filterExpression='created_at > :min' --filterValues='min```N```0'
~~~~

The default `--numbers=exact` expects Int64 for integer literals that fit
and Decimal128 for other numbers. Use `--numbers=double` for the original
double-based converter. The latter still rejects rounding, including
numbers such as 0.1 that have no exact binary64 representation. A lossy
key cannot be used safely for a lookup, so the check stops.

The command needs DynamoDB DescribeTable, DescribeTimeToLive, Scan and
GetItem, plus MongoDB find and listIndexes. It uses strongly consistent
DynamoDB reads, MongoDB primary reads with majority read concern, and
one table at a time. `--qpsFull` limits Scan and GetItem calls together
(default 100 per second, excluding SDK retries). `--qpsFullBatchNum`
limits evaluated items per Scan page (default 128). A full verification
can consume substantial read capacity, even for a selective filter.

## Interpret the results

Each completed table produces one JSON line on stdout with row counts and
a schema assessment. Diagnostics go to stderr. No row values are written.
Check the process exit status and the complete set of expected table names.

| Exit | Meaning |
| --- | --- |
| 0 | Both passes matched, at least one row selected in each table, no schema review flags. |
| 1 | Incomplete check, including invalid arguments, an inaccessible table or index list, a failed read, or an unsafe key. Earlier output may be partial. |
| 2 | Different counts, missing rows or unequal documents. |
| 3 | No data differences found, but an empty selection or a schema condition requires review. |

An incomplete check takes precedence over differences. Differences
take precedence over review flags. The existing command without the
`strict` subcommand retains its report-only behavior. Negative sample
counts are rejected.

- **Forward** checks every selected item by its complete mapped primary
  key. Filtered pages with zero matches are followed until the scan ends.
- **Reverse** reads every target document and looks up its source key.
  GetItem does not evaluate Scan filters. Extra rows whose keys exist
  outside the filter are detected through the selected and target counts
  together with the forward pass. The two mismatch counters can refer to
  the same row.
- **Values** require BSON type fidelity, including binary subtype, nested
  documents, ordered Lists and unordered Sets. Only a generated ObjectID
  is accepted as an extra top-level `_id`. Key names containing dots or
  starting with a dollar sign cannot form safe selectors.
- **Schema** checks exact ordered primary and secondary key coverage in
  visible, non-partial, non-sparse ascending or descending indexes without
  a custom collation. Primary keys require uniqueness. Hashed indexes and
  missing GSI or LSI coverage need review. Any active or changing DynamoDB
  TTL policy or MongoDB TTL index requires review because numeric epoch
  seconds alone do not provide date-based expiration. No indexes or fields
  are created. Check index projections, distribution, expiry and actual
  query plans separately.
