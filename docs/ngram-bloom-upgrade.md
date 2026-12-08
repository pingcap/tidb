# TiFlash N-gram Bloom column configuration

Use this setting on a Classic TiFlash replica when selective substring searches
read large text columns. A summary can rule out a Stable pack. TiFlash still
evaluates the original SQL predicate on the remaining rows. Delta rows remain
eligible, including values inserted or updated after compaction.

## Configure a column

Use an account with ALTER on the table. Each statement configures one column
by ID. SET requires a positive replica count and can run while replicas are
catching up. SET and UNSET only change metadata. They create no TiKV keys,
index access paths or backfill jobs.

```sql
CREATE TABLE assets (
    id BIGINT PRIMARY KEY,
    label TEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
);
ALTER TABLE assets SET TIFLASH REPLICA 1;
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 3;
SHOW WARNINGS;

SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, GRAM_SIZE
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM
WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'assets';
```

Choose 2 for searches containing two consecutive literal characters, such as
`'%退款%'`. Choose 3 when searches typically have longer literal runs. A wildcard
breaks a run. A repeated SET replaces the previous size. Repeating the same SET
or removing an absent configuration is a no-op.

```sql
ALTER TABLE assets SET TIFLASH NGRAM_BLOOM ON COLUMN label GRAM_SIZE 2;
```

- Eligible columns are public, non-generated CHAR, VARCHAR, TEXT, BINARY,
  VARBINARY and BLOB types, including the TEXT and BLOB size variants.
  The declared length must accommodate the gram size. Hidden columns, ENUM,
  SET, JSON and non-string types are ineligible.
- TiFlash checks the **LIKE expression** under the new collation protocol.
  It supports binary, utf8_bin and utf8mb4_bin with a direct column or
  LOWER(column), a constant pattern and an ASCII escape. An unsupported
  default collation such as utf8mb4_general_ci or utf8mb4_unicode_ci produces
  a warning. The setting still incurs write CPU and storage costs. A COLLATE
  clause may introduce a CAST and can change matching semantics.
- A rename keeps the column ID. Dropping a column removes its setting. Adding
  another column with the same name starts without it. Remove the setting before
  a conversion that rebuilds the column or makes it ineligible. TRUNCATE retains
  the configuration. CREATE TABLE LIKE copies it independently for a regular
  table. Partition exchange uses the configuration of the new logical owner.
  Replica count zero retains the settings and permits UNSET.

## Inspect each physical replica

The first view above shows TiDB's desired configuration. Replica availability
indicates replication progress. Inspect the applied settings and active files
separately with the following on-demand query. Reading summary directories
can incur I/O. Filter TIFLASH_INSTANCE to inspect a single store.

```sql
SELECT TIDB_DATABASE, TIDB_TABLE, TABLE_ID, PHYSICAL_TABLE_ID, PARTITION_NAME,
       COLUMN_NAME, COLUMN_ID, TIFLASH_INSTANCE,
       DESIRED_GRAM_SIZE, APPLIED_GRAM_SIZE, CONFIG_SYNCED, CONFIG_READ_TSO,
       STORE_INITIALIZED, TOTAL_STABLE_PACKS, COVERED_PACKS, UNCOVERED_PACKS,
       GRAM_SIZE_MISMATCH_PACKS, MISSING_SUMMARY_PACKS, UNREADABLE_PACKS,
       INDEX_BYTES, ROUND(100 * COVERED_PACKS / NULLIF(TOTAL_STABLE_PACKS, 0), 2) AS covered_pct,
       CASE WHEN UNCOVERED_PACKS > GRAM_SIZE_MISMATCH_PACKS + UNREADABLE_PACKS
            THEN 'UNKNOWN' END AS historical_build_reason
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM_STATUS
WHERE TIDB_DATABASE = DATABASE() AND TIDB_TABLE = 'assets'
ORDER BY PHYSICAL_TABLE_ID, COLUMN_ID, TIFLASH_INSTANCE;
```

- Each reported physical table, column and instance has its own row. Keep
  replicas and columns separate when calculating percentages. A size of zero
  means absent on that side. CONFIG_SYNCED compares the two sizes for the
  column. CONFIG_READ_TSO identifies the metadata read. A synchronized column
  can have zero coverage.
- TiDB adds a row for a requested column missing on a reported replica.
  COLUMN_ID = 0 denotes a storage with no desired columns, applied columns or
  remaining summaries. An unregistered storage has no row. A missing row
  establishes neither synchronization nor coverage. A failed instance request
  fails the query. The views respect table privileges. Instances and pages
  are sampled separately, so repeat the query after concurrent DDL or compaction.
- STORE_INITIALIZED = 0 gives NULL coverage and byte counts. The denominator
  counts active physical Stable packs once per store and excludes Delta.
  COVERED_PACKS counts matching directory entries for the **applied** size.
  A later query can still fall back if bitmap validation fails.
- GRAM_SIZE_MISMATCH_PACKS includes summaries for a different size and residual
  summaries after UNSET. MISSING_SUMMARY_PACKS counts packs in files with no
  summary subfile for the column. UNREADABLE_PACKS counts failures inspecting
  metadata. A present directory can also lack entries for individual packs.
  Historical causes are **UNKNOWN**. Missing summaries alone cannot distinguish
  older files from writer decisions. TiFlash `system.events` counters prefixed
  with `DMFileNGramBloom` can help diagnose current builds across the instance.

## Accelerate existing data when needed

New Stable writes pick up the applied configuration. Older files gain coverage
gradually as they are rewritten. To request an earlier rewrite, run the
independent command below and check warnings in the same session.

```sql
ALTER TABLE assets COMPACT TIFLASH REPLICA;
SHOW WARNINGS;
-- For a partitioned table, limit the work to one named partition.
-- ALTER TABLE assets COMPACT PARTITION p0 TIFLASH REPLICA;
```

The matching TiFlash build refreshes metadata before rewriting each physical
table on each store. There is no need to wait for periodic schema sync after
SET. Concurrent DDL can change the target between stores. On a warning, inspect
the affected replica and partition before retrying. A metadata-change warning
can also reflect another table alteration. Successful compaction cannot guarantee
full coverage. Writer input limits, saturation, invalid UTF-8, file budgets and
storage format can all limit it. TiFlash manages these writer settings.

## Verify pruning

```sql
EXPLAIN ANALYZE SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';

EXPLAIN ANALYZE SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets])
    SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE LOWER(label) LIKE '%needle%';
```

Confirm the actual scan runs on TiFlash. The global/session variable
`tidb_enable_tiflash_ngram_bloom` defaults to ON. It controls reads only.
Look for `ngram_bloom` alongside `tiflash_scan` on the scan operator.

| Field | Meaning for this scan |
| --- | --- |
| candidate_packs | Remaining Stable packs after earlier filters |
| covered_packs, probed_packs | Packs with usable summaries and packs probed at least once. The current reader probes every usable summary, so these counts coincide. |
| probe_attempts | Probe work across predicates and columns |
| skipped_packs | Packs eliminated by Bloom pruning |
| read_bytes, range_skips | Summary bytes read and reads avoided by the single-pack cost check |
| disabled_by_setting | The read switch disabled pruning |

Two AND predicates can probe 12 packs 24 times and eliminate all 12.
Compare skipped packs with candidates. These counters accumulate scan work.
A physical pack read in two ranges can contribute twice. For inventory use
the status view.

With the switch on, ordinary scans can omit the section. Check the configured
column, the applied size, the physical coverage and the pushed-down expression.
OR, NOT, casts, short literals, unsupported collations and scans outside the
bitmap and rough-set path can prevent probing. A size mismatch can cause
header reads but zero probes. Use the status view to distinguish mismatch
from missing files. Instance counters include concurrent requests.

## Remove a setting and back up configurations

```sql
ALTER TABLE assets UNSET TIFLASH NGRAM_BLOOM ON COLUMN label;
```

After synchronization, reads and new writes stop using the setting. Remaining
summaries disappear as files are rewritten. BR snapshot and incremental restore
preserve column settings separately from replica placement. Verify the desired
view after restore and check replica placement independently.

For a logical export, save the output of this query alongside the table DDL
and data. SHOW CREATE TABLE, SHOW INDEX and STATISTICS omit this setting.
Restore the tables and configure replicas before replaying the saved statements.
Replaying by name resolves the restored column IDs. For tables intentionally
left without replicas, retain the statements until replicas are configured.

```sql
SELECT CONCAT('ALTER TABLE `', REPLACE(TABLE_SCHEMA, '`', '``'), '`.`',
              REPLACE(TABLE_NAME, '`', '``'),
              '` SET TIFLASH NGRAM_BLOOM ON COLUMN `',
              REPLACE(COLUMN_NAME, '`', '``'), '` GRAM_SIZE ', GRAM_SIZE, ';')
FROM INFORMATION_SCHEMA.TIFLASH_NGRAM_BLOOM
ORDER BY TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME;
```
