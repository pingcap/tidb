-- gorun 2d5f0e4a879e
OK
OK
RS:Projection|10000.00|root||and(ge(test.t.j, cast(test.t.s, json BINARY)), le(test.t.j, cast(q, json BINARY)))->Column#6;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
RS:1|1;2|0;3|1;4|0;5|0
RS:1|1;2|0;3|1;4|0;5|0
RS:1|1|1;2|0|1;3|1|1;4|1|0;5|1|0
RS:1|0;2|1;3|0;4|0;5|0
RS:1|1;2|0;3|1;4|0;5|0
RS:1;3
RS:2;4;5
RS:1;2;3
RS:1
RS:1|1;2|1;3|1;4|0;5|0
RS:2
RS:1;2;3;4;5
RS:1;2
RS:1;2
RS:1
RS:
RS:  └─Selection|8000.00|cop[tikv]||ge(test.t.j, cast("a", json BINARY)), le(test.t.j, cast("q", json BINARY));TableReader|8000.00|root||data:Projection;└─Projection|8000.00|cop[tikv]||test.t.id;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:1|b|"a";2|b|1;3|b|"b";4|{"a": 1}|b;5|b|[1]
