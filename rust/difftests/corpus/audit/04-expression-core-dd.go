-- gorun 2d5f0e4a879e
OK
OK
RS:  └─Selection_10|8000.00|cop[tikv]||ge(cast(test.m.d, double BINARY), 2.0200101e+07), le(cast(test.m.d, double BINARY), 2.0200101e+07);TableReader_11|8000.00|root||data:Projection_5;└─Projection_5|8000.00|cop[tikv]||test.m.id;└─TableFullScan_9|10000.00|cop[tikv]|table:m|keep order:false, stats:pseudo
RS:TableDual_6|0.00|root||rows:0
RS:TableDual_6|0.00|root||rows:0
RS:  └─Selection_10|10.00|cop[tikv]||eq(test.m.d, 2020-01-01);TableReader_11|10.00|root||data:Projection_5;└─Projection_5|10.00|cop[tikv]||test.m.id;└─TableFullScan_9|10000.00|cop[tikv]|table:m|keep order:false, stats:pseudo
RS:1;2
RS:
RS:
RS:
RS:
RS:
RS:
RS:
RS:1;2
RS:1;2
RS:1;2
RS:1
RS:1;2
RS:1
RS:1
