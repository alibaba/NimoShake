[![CI](https://github.com/alibaba/NimoShake/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/alibaba/NimoShake/actions/workflows/ci.yml)

NimoShake: sync from dynamodb to mongodb, including full sync and increase sync.<br>
NimoFullCheck: check data consistency after syncing.<br>
These two tools are developed and maintained by NoSQL Team in Alibaba-Cloud Database department.<br>

* [中文文档介绍](https://yq.aliyun.com/articles/717439)
* [binary download](https://github.com/alibaba/NimoShake/releases)

# Usage
---
NimoShake:
`./nimo-shake -conf=nimo-shake.conf`<br>
## MongoDB conversion and row filters

With `convert.type = mchange`, integer literals that fit in BSON Int64 are stored
as Int64. Other numbers use Decimal128. The legacy `change` converter uses
Decimal128 for all numbers. Check readers that expect BSON doubles before
upgrading. Conversion fails if a number cannot be stored exactly or if mapping
`_id` would overwrite another field.

The sample configuration contains an active time filter. Clear both
`full.read.filter_expression` and `full.read.filter_attributevalues` to copy
all rows. For a filtered migration, a minimal example is

~~~~ini
full.read.filter_expression = created_at > :min
full.read.filter_attributevalues = min```N```0
~~~~

With `sync_mode = all`, filtered tables require `NEW_AND_OLD_IMAGES`.
Updates that enter the selected range insert a document. Updates that leave
it delete the document. Incremental sync and verification support string and
number comparisons, `BETWEEN`, string `begins_with`, document paths, parentheses
and `AND`, `OR`, `NOT`. Unsupported expressions stop the job. Full-only sync
continues to pass the filter to DynamoDB Scan.

With `sync_mode = all`, the engine records the conversion format in the
file or MongoDB checkpoint status. Upgrading `mchange` or `change` from a
release that wrote unversioned checkpoints requires a fresh full copy into
a clean target with a new checkpoint store. Startup rejects missing or
incompatible formats before changing the destination or resetting checkpoints.
Do not edit a checkpoint to bypass this check. Resuming cannot repair
rounded keys or remove rows copied under a different filter. Start a fresh
copy if the filter changes.

**Rollback warning.** Never run an older NimoShake binary against the
upgraded target or checkpoint store. The legacy MongoDB writer can leave
the new conversion marker intact while writing rounded keys alongside exact
ones. Restarting the new binary cannot detect that mix from the marker.
To roll back, stop the job and restore the **matching pre-upgrade target and
checkpoints** from the same recovery point, or start a fresh full copy into
a clean target with a new checkpoint store. In-place downgrade is unsupported.

## Verify both directions with NimoFullCheck

Use the same database (`-i`), table selection and `convert._id` prefix as
the migration. This example checks the filtered copy above with `mchange`.
Omit both filter arguments for an unfiltered migration and omit `--convertId`
if the prefix is empty.

~~~~sh
for mode in dynamodb mongodb; do
  ./nimo-full-check --sourceAccessKeyID="$AWS_ACCESS_KEY_ID" \
    --sourceSecretAccessKey="$AWS_SECRET_ACCESS_KEY" --sourceRegion="$AWS_REGION" \
    --sourceSessionToken="${AWS_SESSION_TOKEN:-}" -t "$MONGODB_URI" -i "$DATABASE" \
    --filterCollectionWhite=orders --convertId=pre \
    --filterExpression='created_at > :min' --filterValues='min```N```0' \
    -m "$mode" --sample=0 -d "diff-$mode" || exit 1
done
~~~~

`--sample=0` checks every row. Inspect **both** output directories even on
a successful exit. The DynamoDB pass finds missing target rows and the MongoDB
pass finds extra rows. Difference files may contain complete documents.
Strongly consistent reads consume more DynamoDB capacity and do not provide
a shared snapshot across requests. For a final check, pause source writes
and let the stream drain before running both passes.

# Shake series tool
---
We also provide some tools for synchronization in Shake series.<br>

* [MongoShake](https://github.com/aliyun/MongoShake): mongodb data synchronization tool.
* [RedisShake](https://github.com/aliyun/RedisShake): redis data synchronization tool.
* [RedisFullCheck](https://github.com/aliyun/RedisFullCheck): redis data synchronization verification tool.
* [NimoShake](https://github.com/alibaba/NimoShake): sync dynamodb to mongodb.


