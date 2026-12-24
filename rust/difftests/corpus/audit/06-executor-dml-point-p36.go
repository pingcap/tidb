-- gorun 2d5f0e4a879e
OK
OK
RS:0
RS:1|1|a|1|[1, 2]
RS:1;2;3;5
RS:5
OK
RS:0
RS:0
RS:0
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "primary"
OK
RS:0|5
RS:0|5
RS:0|5
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "primary"
OK
RS:1|1|a|1|[1, 2];2|2|B|2|[2];3|3|c|3|[];4|<nil>|<nil>|<nil>|<nil>;5|5|a |5|[5]
RS:<nil>;B;a;a ;c
OK
OK
RS:0
RS:0
RS:0
RS:0
RS:0
RS:0
RS:0
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "primary"
OK
RS:0|4
RS:0|4
RS:0|4
RS:0|4
RS:0|4
RS:0|4
RS:0|4
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 29 near "primary"
OK
OK
OK
OK
RS:1|1;2|2
RS:<nil>|3;Bcd|2;abc|1;x |4
ERR: 1105 secondary index nosuch does not exist
ERR: 1105 secondary index `nosuch` is not found in table `t`
ERR: 1105 secondary index `nosuch` is not found in table `t`
ERR: 1105 admin check only supports one table at a time
ERR: 1146 Table 'test.nosuch' doesn't exist
RS:test|t|0|8|8
RS:test|g|0|24|24;test|t|0|8|8
OK
OK
RS:0
RS:0
ERR: 1105 runtime error: slice bounds out of range [::24] with capacity 8
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 30 near "primary"
RS:0|3
RS:0|3
RS:0|3
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 30 near "primary"
OK
ERR: 1105 runtime error: slice bounds out of range [:1] with capacity 0
OK
OK
RS:0
RS:0|3
RS:2|1
OK
OK
RS:0
RS:0|2
RS:1|1;2|2
OK
OK
ERR: 1105 secondary index `b` is not found in table `v`
ERR: 1105 secondary index `b` is not found in table `v`
RS:test|v|1|1|1
OK
ERR: 8006 `admin check table` is unsupported on temporary tables.
RS:0
RS:0|0
ERR: 8006 `admin check index` is unsupported on temporary tables.
OK
OK
OK
RS:0|2
RS:0
RS:1;2;3
OK
RS:1;2
OK
OK
RS:0|2
RS:0
OK
