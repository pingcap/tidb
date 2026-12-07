# TiFlash N-gram Bloom column configuration

Upgrade TiFlash first. Without configuration the new reader scans existing data normally.
Before enabling writes, upgrade every TiDB instance, including the DDL owner, standby
servers and any instance that can rejoin. An old owner can cancel the unknown DDL
action. An old server rewriting table metadata can silently discard the configuration.
Do not use this feature during a mixed TiDB rollout.

## Configure and inspect

Grant ALTER on the table. SET requires a positive TiFlash replica count. It can run
before the replica is available. Each statement configures one ordinary string column.
A second SET replaces the size atomically. Both SET and UNSET are idempotent.

```sql
ALTER TABLE articles SET TIFLASH REPLICA 1;
ALTER TABLE articles SET TIFLASH NGRAM_BLOOM ON COLUMN content GRAM_SIZE 3;
ALTER TABLE articles SET TIFLASH NGRAM_BLOOM ON COLUMN content GRAM_SIZE 2;
SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, GRAM_SIZE
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM;
ALTER TABLE articles UNSET TIFLASH NGRAM_BLOOM ON COLUMN content;
```

The view reports the desired configuration on tables visible to the current user.
Actual summary coverage depends on Stable writes and compaction. The query switch
`tidb_enable_tiflash_ngram_bloom` only controls reads. Setting the replica count to
zero retains the configuration and still permits UNSET. Column renames preserve
the configuration. UNSET before a type change that rebuilds the column.

## Logical backup and rollback

SHOW CREATE TABLE, SHOW INDEX and STATISTICS contain no synthetic index.
Save the four columns from the view alongside logical exports using an account
with access to all relevant tables. After restoring the tables and configuring
replicas, replay SET for each saved row using the restored names, quoting each
identifier and doubling embedded backticks. A CREATE TABLE dump alone loses these settings.

Before downgrading TiDB, stop clients and restore jobs that could introduce
configurations, drain DDL, and run UNSET for every row in the view. Verify the
view is empty on all servers. Let historical transactions finish and the GC safe
point pass the last change. Restore older backups containing configured tables
only on versions that understand the metadata.
