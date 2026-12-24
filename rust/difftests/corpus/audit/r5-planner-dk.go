-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|0
OK
RS:{"Id":5,"partition_id":T,"table_id":"T"}
RS:{"Id":5,"partition_id":T,"table_id":"T"}
RS:{"Id":5,"partition_id":T,"table_id":"T"}
RS:{"index_id":1,"index_vals":{"v":"z"},"partition_id":T,"table_id":T}
ERR: 1735 Unknown partition 'px' in table 'p'
ERR: 1105 not a partitioned table
ERR: 1146 Table 'test.nope' doesn't exist
ERR: 1146 Table 'nope.t' doesn't exist
RS:7480000000000000805f728000000000000000
ERR: 1105 pk column count mismatch, expected 2, got [28145802513456]
ERR: 1105 pk column count mismatch, expected 2, got [28145802515744 28145802517408 28145802517824]
RS:<nil>
RS:<nil>
RS:0
RS:38
ERR: 1105 index not found
ERR: 1105 column count mismatch, expected 2 (index length + pk/rowid length), got 1
RS:<nil>
RS:58|76
RS:0000000005
ERR: 1292 Incorrect datetime value: 'bad'
RS:
RS:0000000005
RS:5f72800009184e729fff
RS:5f728000000000000000|5f728000000000000007
RS:zz||<nil>|7480
RS:Warning|1105|invalid key: ;Warning|1105|invalid key: ;Warning|1105|invalid key: 7480
RS:{"_tidb_rowid":5,"table_id":"1000000"}
RS:{"index_id":1,"index_vals":"10","table_id":1000000}
RS:{"table_id":1000000}
RS:7480000000000F42405F720405|{"handle":"{10}","table_id":1000000}
RS:Warning|8045|invalid record key - "7480000000000f42405f720405" invalid encoded key, expected length: 9, actual length: 2
RS:748000000000000F5|7480000000000000
RS:Warning|1105|invalid key: 7480000000000000;Warning|1105|invalid key: 748000000000000F
OK
