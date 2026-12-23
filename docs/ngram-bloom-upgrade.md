# TiFlash N-gram Bloom column configuration

Use this setting on a Classic TiFlash replica when selective substring searches
read large text columns. Use TiDB and TiFlash builds that both support
column-level N-gram Bloom filters. Both components must agree on schema
action `97` for SET and UNSET and DAG flag bit `13` (`8192`) to disable
pruning. TiDB uses the same action number in DDL history and schema diffs.

A summary can rule out a Stable pack. TiFlash still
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
breaks a run. SET replaces the previous size. Repeating the same SET or removing
an absent configuration leaves the settings unchanged. Each successful statement
still publishes a new schema version and schema diff for incremental backup.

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
  another column with the same name starts without it. TRUNCATE retains the
  configuration. CREATE TABLE LIKE copies it independently for a regular
  table. Partition exchange uses the configuration of the new logical owner.
- Setting the replica count to zero retains the configuration and permits UNSET.
  Even at zero replicas, run `UNSET TIFLASH NGRAM_BLOOM` before a type conversion
  that might require checking existing values, rebuilding the column or an index,
  or making the column ineligible. For example, narrowing `VARCHAR(20)` to
  `VARCHAR(10)` requires UNSET. Widening it to `VARCHAR(30)` with the same
  character set and collation keeps the setting.

## When settings take effect

The view shows TiDB's desired configuration. Each TiFlash replica applies SET
and UNSET asynchronously during schema synchronization. COMPACT uses the
configuration already active on that replica. A compaction immediately after
SET or UNSET can therefore use the previous configuration.

New Stable files use the local setting. Existing files pick up changes as
they are rewritten. Files without a matching summary are scanned normally.
The session or global variable `tidb_enable_tiflash_ngram_bloom` controls
only query-time pruning and defaults to ON. Use SET_VAR to disable it
for a single statement. The TiKV short-circuit expression setting is
independent of this switch.

```sql
EXPLAIN SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE label LIKE '%退款%';

SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) SET_VAR(tidb_enable_tiflash_ngram_bloom=OFF) */ id
FROM assets WHERE label LIKE '%退款%';
SELECT /*+ READ_FROM_STORAGE(TIFLASH[assets]) */ id
FROM assets WHERE label LIKE '%退款%';
```

Compare the returned IDs without relying on row order. Check the TiFlash plan
and the change in TiFlash's `DMFileNGramBloomPackProbes` and
`DMFileNGramBloomPackMisses` counters on an otherwise idle replica.
A positive miss count means TiFlash skipped Stable packs. Ordered scans with
`keep order:true` bypass the bitmap read path and can show zero probes even
when the switch is ON.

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
