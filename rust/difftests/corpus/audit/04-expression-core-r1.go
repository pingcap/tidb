-- gorun 2d5f0e4a879e
OK
OK
RS:4|100|4
RS:Projection|1.00|root||test.s1.id, test.s1.a, test.s1.b;└─Point_Get|1.00|root|table:s1, index:uk(tidb_shard(`a`), a)|
OK
OK
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
OK
OK
RS:4|100|4;5|200|5
RS:1|1|1;3|3|3
RS:3|3|3;4|100|4
OK
OK
RS:1;2;3
RS:IndexReader|3333.33|root||index:Projection;└─IndexRangeScan|3333.33|cop[tikv]|table:b1, index:iv(v)|range:["\xff",+inf), keep order:false, stats:pseudo;└─Projection|3333.33|cop[tikv]||test.b1.id
RS:1
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:b1, index:iv(v)|range:["\xff%","\xff%"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.b1.id
RS:5
RS:1;3;4
RS:1;2;3;4
RS:3;4
RS:3;4
RS:1
RS:1;2
RS:  └─Selection|250.00|cop[tikv]||like(test.b1.g, "a_", 92);IndexReader|250.00|root||index:Projection;└─IndexRangeScan|250.00|cop[tikv]|table:b1, index:ig(g)|range:["\x00A","\x00B"), keep order:false, stats:pseudo;└─Projection|250.00|cop[tikv]||test.b1.id
RS:  └─Selection|250.00|cop[tikv]||like(test.b1.g, "ab%", 92);IndexReader|250.00|root||index:Projection;└─IndexRangeScan|250.00|cop[tikv]|table:b1, index:ig(g)|range:["\x00A\x00B","\x00A\x00C"), keep order:false, stats:pseudo;└─Projection|250.00|cop[tikv]||test.b1.id
RS:  └─Selection|250.00|cop[tikv]||like(test.b1.c, "a %", 92);IndexReader|250.00|root||index:Projection;└─IndexRangeScan|250.00|cop[tikv]|table:b1, index:ic(c)|range:["a","a!"), keep order:false, stats:pseudo;└─Projection|250.00|cop[tikv]||test.b1.id
