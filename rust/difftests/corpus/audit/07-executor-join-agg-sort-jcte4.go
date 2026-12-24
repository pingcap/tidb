-- gorun 2d5f0e4a879e
OK
OK
RS:optimized
RS:10;5;6;7;8;9
RS:10;6;7;8;9
RS:HashJoin|8000.00|root||Null-aware anti semi join, left side:TableReader, equal:[eq(test.e.x, test.e.x)];│   └─TableFullScan|10000.00|cop[tikv]|table:e|keep order:false, stats:pseudo;│ └─Selection|10.00|cop[tikv]||eq(test.e.k, 5);└─TableFullScan|10000.00|cop[tikv]|table:a|keep order:false, stats:pseudo;└─TableReader(Probe)|10000.00|root||data:TableFullScan;├─TableReader(Build)|10.00|root||data:Selection
RS:HashJoin|12500.00|root||inner join, equal:[nulleq(test.e.x, test.e.x)];│ └─TableFullScan|10000.00|cop[tikv]|table:b|keep order:false, stats:pseudo;└─TableFullScan|10000.00|cop[tikv]|table:a|keep order:false, stats:pseudo;└─TableReader(Probe)|10000.00|root||data:TableFullScan;├─TableReader(Build)|10000.00|root||data:TableFullScan
OK
OK
ERR: 1105 unsupport column type for pre-alloc 225
RS:1|1;2|2;3|3;4|4
RS:2;3
