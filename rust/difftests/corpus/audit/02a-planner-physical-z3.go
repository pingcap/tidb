-- gorun 2d5f0e4a879e
OK
OK
RS:Apply|8000.00|root||CARTESIAN anti semi join, left side:TableReader;│ └─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;└─TableDual(Probe)|0.00|root||rows:0;├─TableReader(Build)|10000.00|root||data:TableFullScan
RS:Apply|8000.00|root||CARTESIAN anti semi join, left side:TableReader;│ └─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;└─TableDual(Probe)|0.00|root||rows:0;├─TableReader(Build)|10000.00|root||data:TableFullScan
RS:Apply|10000.00|root||CARTESIAN left outer join, left side:TableReader;│ └─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;└─Projection(Probe)|0.00|root||1->Column#19;└─TableDual|0.00|root||rows:0;├─TableReader(Build)|10000.00|root||data:TableFullScan
RS:ScalarSubQuery|N/A|root||Output: ScalarQueryCol#14, ScalarQueryCol#15, ScalarQueryCol#16, ScalarQueryCol#17, ScalarQueryCol#18, ScalarQueryCol#19;TableReader|10000.00|root||data:TableFullScan;└─TableDual|0.00|root||rows:0;└─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo
RS:ScalarSubQuery|N/A|root||Output: ScalarQueryCol#14, ScalarQueryCol#15, ScalarQueryCol#16, ScalarQueryCol#17, ScalarQueryCol#18, ScalarQueryCol#19;TableReader|10000.00|root||data:TableFullScan;└─TableDual|0.00|root||rows:0;└─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo
RS:StreamAgg|1.00|root||funcs:count(1)->Column#7;└─TableDual|0.00|root||rows:0
RS:Projection|0.00|root||1->Column#7;└─TableDual|0.00|root||rows:0
RS:Projection|0.00|root||1->Column#13;└─TableDual|0.00|root||rows:0
RS:ScalarSubQuery|N/A|root||Output: ScalarQueryCol#14, ScalarQueryCol#15, ScalarQueryCol#16, ScalarQueryCol#17, ScalarQueryCol#18, ScalarQueryCol#19;TableDual|0.00|root||rows:0;└─TableDual|0.00|root||rows:0
