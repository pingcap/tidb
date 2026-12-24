-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 1054 Unknown column 't.a' in 'field list'
RS:1
RS:Warning|1105|FOR UPDATE OF references the base table name while the table is aliased. Use the alias 'x' in OF to make the lock target explicit.
RS:1
RS:
RS:1
RS:Warning|1105|FOR UPDATE OF references the base table name while the table is aliased. Use the alias 'x' in OF to make the lock target explicit.
RS:1
RS:Warning|1105|FOR UPDATE OF references the base table name while the table is aliased. Use the alias 'x' in OF to make the lock target explicit.
RS:1
RS:
ERR: 1109 Unknown table 'nosuch' in locking clause
ERR: 1109 Unknown table 'nodb.x' in locking clause
RS:1
RS:
RS:1
RS:
ERR: 1109 Unknown table 't' in locking clause
RS:Error|1109|Unknown table 't' in locking clause
ERR: 1109 Unknown table 'd' in locking clause
ERR: 1109 Unknown table 't' in locking clause
RS:1|1
RS:1|1
RS:Warning|1105|FOR UPDATE OF references the base table name while the table is aliased. Use the alias 'd' in OF to make the lock target explicit.
ERR: 1109 Unknown table 't' in locking clause
RS:1
ERR: 1109 Unknown table 't' in locking clause
RS:1|1
RS:1
RS:1
RS:1|1|1
RS:1
RS:1
RS:1
RS:1
RS:1
RS:1
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1109 Unknown table 't' in locking clause
RS:1
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
OK
RS:1|1
ERR: 1109 Unknown table 't' in locking clause
RS:1|1
RS:Warning|1105|FOR UPDATE OF references the base table name while the table is aliased. Use the alias 'x' in OF to make the lock target explicit.
RS:    │ └─TableFullScan|cop[tikv]|table:u|keep order:true, stats:pseudo;    └─TableReader(Probe)|root||data:TableFullScan;    ├─TableReader(Build)|root||data:TableFullScan;  └─MergeJoin|root||inner join, left key:test.t.a, right key:test.u.a;Projection|root||test.t.a;└─SelectLock|root||for update 0;└─TableFullScan|cop[tikv]|table:x|keep order:true, stats:pseudo
