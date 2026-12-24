-- gorun 2d5f0e4a879e
OK
OK
RS:Point_Get|1.00|root|table:t|handle:1
RS:Point_Get|1.00|root|table:t|handle:2
RS:IndexReader|3333.33|root||index:IndexRangeScan;└─IndexRangeScan|3333.33|cop[tikv]|table:t, index:a(a)|range:(2,+inf], keep order:false, stats:pseudo
RS:2|2
RS:Update|N/A|root||N/A;└─Point_Get|1.00|root|table:t|handle:2
RS:Projection|10000.00|root||3->Column#4;└─IndexFullScan|10000.00|cop[tikv]|table:t, index:a(a)|keep order:false, stats:pseudo;└─IndexReader|10000.00|root||index:IndexFullScan
RS:7|2
RS:7
RS:Selection|8000.00|root||eq(test.t.a, found_rows());└─IndexFullScan|10000.00|cop[tikv]|table:t, index:a(a)|keep order:false, stats:pseudo;└─IndexReader|10000.00|root||index:IndexFullScan
RS:IndexReader|10.00|root||index:IndexRangeScan;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:a(a)|range:[-1,-1], keep order:false, stats:pseudo
RS:TableDual|0.00|root||rows:0
RS:IndexReader|10.00|root||index:IndexRangeScan;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:a(a)|range:[0,0], keep order:false, stats:pseudo
