-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
RS:1|1|a|1;2|2|bb|20;40|<nil>|d|4;5|5|e|5
RS:2|2|bb|20
RS:
RS:5|5|e|5
RS:1|1|a|1;2|2|bb|20;40|<nil>|d|4;5|5|e|5
RS:1|1|a|1;2|2|bb|20;5|5|e|5
RS:5|5|e|5
RS:
RS:bb;d;e
RS:20;4;5
RS:20;5
RS:1|1|a|1;40|<nil>|d|4
RS:1|1|a|1;2|2|bb|20;5|5|e|5
RS:2|2|bb|20;40|<nil>|d|4;5|5|e|5
RS:4|30|e|1
RS:20
RS:4
RS:40|<nil>|d|4;5|5|e|5
RS:2
OK
RS:1|1|a|1;2|2|bb|21;40|<nil>|d|4;5|5|e|6
OK
ERR: 1062 Duplicate entry '3' for key 't.PRIMARY'
ERR: 1062 Duplicate entry '2' for key 't.u'
RS:1|1|a|1;2|2|bb|21;3|3|n|3;40|<nil>|d|4;5|5|e|6
OK
OK
RS:
OK
OK
OK
OK
RS:1|1|a|1;2|2|bb|21;3|3|n|3;40|<nil>|d|4;5|5|e|6
ERR: 1305 SAVEPOINT b does not exist
OK
ERR: 1305 SAVEPOINT a does not exist
OK
RS:1|1|a|1;2|2|bb|21;3|3|n|3;40|<nil>|d|4;5|5|e|6
OK
OK
OK
ERR: 1062 Duplicate entry '1' for key 'tt.u'
OK
RS:Warning|1062|Duplicate entry '1' for key 'tt.u'
OK
OK
RS:1|1|zz;6|2|q
OK
OK
OK
OK
RS:10|10|t;1|1|tx
RS:1|1|tx
RS:10|10|t
RS:10|10|t;1|1|tx
RS:10|10|t
OK
RS:1|1|zz;6|2|q
OK
RS:11|<nil>|after;1|1|zz;6|2|q
ERR: 1062 Duplicate entry '100' for key 'tt.PRIMARY'
RS:11|<nil>|after;1|1|zz;6|2|q
RS:1|1|zz|1|1|a|1
OK
RS:11|<nil>|after;6|2|q
OK
RS:12|<nil>|after;7|2|q
OK
OK
RS:1|1|<nil>
OK
OK
OK
RS:
OK
OK
RS:1|1;2|2
RS:1|1
OK
OK
RS:2|2
OK
RS:1|1;2|2
OK
RS:
ERR: 1562 Cannot create temporary table with partitions
ERR: 1215 Cannot add foreign key constraint
OK
OK
RS:5
RS:1|1|a|1;2|2|bb|21;3|3|n|3;40|<nil>|d|4;5|5|e|6
RS:1|1|a|1
RS:1|1|a|1
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
RS:1|1|a|1
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
RS:1|1|a|1
RS:1|1|a|1|1|1|a|1;2|2|bb|21|2|2|bb|21;3|3|n|3|3|3|n|3;40|<nil>|d|4|40|<nil>|d|4;5|5|e|6|5|5|e|6
ERR: 1109 Unknown table 'zz' in locking clause
OK
RS:1|1|a|1
RS:1|1|a|1
