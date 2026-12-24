-- gorun 2d5f0e4a879e
OK
OK
RS:0|0;1|1;1|2;2|1;2|2;3|3;4|4;5|5;6|6;7|7;8|8
RS:1;2;4;6;7
RS:0;3;5;8
RS:1;2;4;6;7
OK
RS:0|0;1|1;1|2;2|1;2|2;3|3;4|4;5|5;6|6;7|7;8|8
RS:0|0;1|1;1|2;2|1;2|2;3|3;4|4;5|5;6|6;7|7;8|8
RS:1;2;4;6;7
RS:    └─Selection|8000.00|cop[tikv]||not(isnull(cast(test.e.x, var_string(4294967295))));  │   └─TableFullScan|10000.00|cop[tikv]|table:e|keep order:false, stats:pseudo;  │ └─Selection|32.00|cop[tikv]||in(test.e.k, 1, 4, 6, 7), not(isnull(cast(test.e.x, var_string(4294967295))));  └─TableReader(Probe)|8000.00|root||data:Selection;  ├─TableReader(Build)|32.00|root||data:Selection;HashAgg|40.00|root||group by:test.e._tidb_rowid, funcs:firstrow(test.e.k)->test.e.k;└─HashJoin|40.00|root||inner join, equal:[eq(test.e.x, test.e.x)];└─TableFullScan|10000.00|cop[tikv]|table:a|keep order:false, stats:pseudo
OK
OK
RS:0|0;0|1;1|0;1|1;2|2
RS:0|0;0|1;0|2;1|0;1|1;1|2
RS:2
