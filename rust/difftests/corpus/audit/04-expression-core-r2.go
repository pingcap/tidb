-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:4|100|4;5|200|5
RS:Warning|1105|skip prepared plan-cache: Batch/PointGet plans may be over-optimized
RS:1|1|1;3|3|3
RS:Warning|1105|skip prepared plan-cache: Batch/PointGet plans may be over-optimized
OK
RS:4|100|4;5|200|5
RS:3|3|3
OK
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
OK
OK
OK
RS:1|1|101;2|2|2;3|3|103;4|100|104;5|200|105
RS:Projection|2.00|root||test.s1.id, test.s1.a, test.s1.b;└─Batch_Point_Get|2.00|root|table:s1, index:uk(tidb_shard(`a`), a)|keep order:false, desc:false
OK
OK
OK
RS:2|2|2
