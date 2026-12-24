-- gorun 2d5f0e4a879e
OK
OK
RS:  └─Selection|10.00|cop[tikv]||eq(test.t.a, "A"), eq(test.t.a, "a");TableReader|10.00|root||data:Projection;└─Projection|10.00|cop[tikv]||test.t.id;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:1
RS:  └─Selection|10.00|cop[tikv]||in(test.t.a, "A", "x"), in(test.t.a, "a", "y");TableReader|10.00|root||data:Projection;└─Projection|10.00|cop[tikv]||test.t.id;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:1
RS:1
RS:1
RS:1
RS:1;2
RS:1
RS:1
RS:1
OK
RS:1
RS:1
RS:1
RS:1
RS:
RS:1
RS:1
RS:1;2
OK
OK
RS:1|z;2|B
OK
RS:2|B
OK
OK
RS:1
RS:1
RS:
RS:1
RS:1
RS:1
RS:1
