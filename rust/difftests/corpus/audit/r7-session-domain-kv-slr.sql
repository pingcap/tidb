set session tidb_slow_log_rules="session_alias:'',query_time:0.05"
-- expect-diff: open audit finding
select @@session.tidb_slow_log_rules
set session tidb_session_alias='abc'
set session tidb_slow_log_rules="db:''"
select @@session.tidb_slow_log_rules
set session tidb_slow_log_rules="session_alias:'';query_time:0.05"
set session tidb_slow_log_rules=""
