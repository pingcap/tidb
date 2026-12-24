-- gorun 2d5f0e4a879e
OK
OK
OK
RS:1
RS:Projection|1.00|root||get_lock(e1, 0)->Column#1;└─TableDual|1.00|root||rows:1
RS:1
RS:Selection|8000.00|root||eq(get_lock("e2", 0), 1);└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
RS:1
RS:0
RS:1|1
RS:2
RS:1;1
RS:2
RS:
RS:1
RS:5
RS:1
RS:5
RS:1
RS:1
RS:0;1
RS:1
OK
RS:0
RS:1
RS:0
OK
RS:1
RS:1
ERR: 1105 EMBED_TEXT is only supported in starter deployment mode
OK
RS:1
RS:1
RS:0
RS:1
RS:1
