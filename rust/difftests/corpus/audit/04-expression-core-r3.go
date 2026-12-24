-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:Projection|2.00|root||test.s1.id, test.s1.a, test.s1.b;└─Batch_Point_Get|2.00|root|table:s1, index:uk(tidb_shard(`a`), a)|keep order:false, desc:false
OK
RS:Projection|1.00|root||test.s1.id, test.s1.a, test.s1.b;└─Point_Get|1.00|root|table:s1, index:uk(tidb_shard(`a`), a)|
OK
RS:Projection|2.00|root||test.s1.id, test.s1.a, test.s1.b;└─Batch_Point_Get|2.00|root|table:s1, index:uk(tidb_shard(`a`), a)|keep order:false, desc:false
OK
OK
OK
RS:4|100|4;5|200|5
RS:1|1|1;3|3|3
OK
RS:4|100|4;5|200|5
RS:
