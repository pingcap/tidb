-- expect-diff: open audit finding
select tidb_decode_binary_plan('AA==')
select tidb_decode_plan('AA==')
select 1
