# Upgrading and rolling back NGRAM_BLOOM

Upgrade all TiDB servers serving the keyspace before creating or restoring an NGRAM_BLOOM definition. This includes standby servers and servers that can rejoin the cluster. Each upgraded server advertises support in its leased server registration. The DDL submitter and owner check registered servers when creating a table or adding the index. A missing capability or a failed lookup blocks publication. On an upgraded TiDB status port, inspect `GET /info/all` and check that every entry in `all_servers_info` has `supports_ngram_bloom: true`. Keep old binaries out of the cluster once definitions exist. An older server that starts later cannot enforce the capability check.

`CREATE TABLE`, including SQL from `SHOW CREATE TABLE`, and BR restore can retain these definitions while the TiFlash replica count is zero. Set the desired replica count after restoring. A separate `CREATE INDEX` on an existing table requires a configured TiFlash replica.

## Before rolling back TiDB

1. Pause jobs and clients that can create or restore these definitions, including BR, flashback and table cloning. Wait for in-flight DDL to finish.
2. Using a user with visibility into all schemas, list the indexes and drop each one on an upgraded TiDB server.

   ```sql
   SELECT DISTINCT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME
   FROM information_schema.statistics
   WHERE INDEX_TYPE = 'NGRAM_BLOOM';
   ```

3. Wait for the DROP jobs to finish and confirm the query returns zero rows on every TiDB server. End transactions and historical reads that can reference the old schema. Wait until the GC safe point passes the last drop so an older binary cannot read or flash back to the indexed schema.
4. Start the older TiDB servers. Restore backups containing these indexes only to clusters that support them. The session read switch `tidb_enable_tiflash_ngram_bloom` controls pruning and leaves index metadata in place.
