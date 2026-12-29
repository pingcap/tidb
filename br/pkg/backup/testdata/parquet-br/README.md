# BR Parquet export fixture

BR v8.5.0 produced these unmodified SSTs with a full database backup from TiDB,
TiKV, and PD v8.5.0. The names describe the table and column family. The
integer table has physical ID 112 and the common-handle table has ID 114.

    CREATE DATABASE parquet_probe;
    CREATE TABLE parquet_probe.ints(
      id BIGINT PRIMARY KEY CLUSTERED, b VARBINARY(512), payload BLOB, KEY idx_b(b)
    );
    INSERT INTO parquet_probe.ints VALUES
      (7,X'00FF41',X'00FF42'), (8,X'414243',REPEAT('x',400)), (9,X'',NULL);
    CREATE TABLE parquet_probe.common(
      a INT, b INT, v BLOB, PRIMARY KEY(a,b) CLUSTERED, KEY idx_v(v(10))
    );
    INSERT INTO parquet_probe.common VALUES (3,4,X'0080FF');

    br backup db --db parquet_probe --pd <pd> --storage local:///backup/fixture

The value for `ints.id = 8` is stored in the default column family. The other
row values are stored in the write column family as short values.
