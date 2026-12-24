-- gorun 2d5f0e4a879e
OK
OK
RS:1|1|1
RS:1|1|1;3|3|3
RS:1|1|1;3|3|3
RS:1|1|1
RS:2|2|2
RS:
RS:2|2|2
RS:4|<nil>|4
RS:4|<nil>|4
RS:1|1|1;3|3|3
RS:2|2|2
RS:2|2|2
RS:
RS:1|1|1
RS:
RS:1|1|1
RS:3|3|3
RS:1|1|1;3|3|3;6|6|6
RS:2|2|2
RS:1|1|1;2|2|2
RS:2|2|2
RS:2|2|2
RS:
OK
OK
RS:1|1|1;2|2|2;4|<nil>|4;5|5|<nil>;6|6|9
OK
OK
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
OK
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
OK
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
OK
OK
RS:6|6|9
OK
RS:1|1|1
RS:Projection|1.00|root||test.s.id, test.s.a, test.s.b;└─Point_Get|1.00|root|table:s, index:uk(tidb_shard(`a`), a)|
RS:Projection|2.00|root||test.s.id, test.s.a, test.s.b;└─Batch_Point_Get|2.00|root|table:s, index:uk2(tidb_shard(`a`), a, b)|keep order:false, desc:false
OK
OK
OK
OK
ERR: 1052 Column 'c' in field list is ambiguous
ERR: 1111 Invalid use of group function
ERR: 1111 Invalid use of group function
RS:1|3|3|xy
OK
RS:1|3|9|xy
OK
RS:1|3|9|6162
ERR: 1052 Column 'a' in field list is ambiguous
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 79 near "key update b=d1.a+d2.b"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 79 near "key update b=d3.a"
OK
OK
