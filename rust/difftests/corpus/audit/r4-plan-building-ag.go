-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:
RS:
RS:
RS:1|<nil>;2|<nil>;3|3;7|3
RS:1|<nil>;2|<nil>;3|1;7|0
RS:1|2;2|<nil>;3|2;7|2
RS:3;7
RS:1;2
RS:3
RS:1;2;3;7
RS:
RS:1|<nil>;2|<nil>;3|3;7|3
ERR: 1056 Can't group on 'c'
RS:1|<nil>;2|<nil>;3|1;7|1
RS:  └─Selection|cop[tikv]||gt(plus(test.t1.b, test.t1.b), 2);Projection|root||test.t1.b, 1->Column;└─TableFullScan|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─TableReader|root||data:Selection
RS:  └─Selection|cop[tikv]||or(gt(test.t1.b, 2), eq(test.t1.b, 1));Projection|root||test.t1.b, 1->Column;└─TableFullScan|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─TableReader|root||data:Selection
RS:  └─TableReader|root||data:TableFullScan;Projection|root||any_value(test.t1.b)->Column, test.t1.a;└─Selection|root||gt(mul(any_value(test.t1.b), any_value(test.t1.b)), 4);└─TableFullScan|cop[tikv]|table:t1|keep order:false, stats:pseudo
OK
OK
RS:
OK
RS:3
RS:
RS:
RS:1;1;1
