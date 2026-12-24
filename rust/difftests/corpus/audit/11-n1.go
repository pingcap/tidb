-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
RS:IndexLookUp|1.00|root||;└─TableRowIDScan(Probe)|1.00|cop[tikv]|table:t|keep order:false;├─IndexRangeScan(Build)|1.00|cop[tikv]|table:t, index:ia(a)|range:[NULL,NULL], keep order:false
RS:IndexReader|1.00|root||index:IndexRangeScan;└─IndexRangeScan|1.00|cop[tikv]|table:t, index:iab(a, b)|range:[NULL,NULL], keep order:false
RS:TableReader|1.00|root||data:Selection;└─Selection|1.00|cop[tikv]||isnull(test.t.a);└─TableFullScan|40.00|cop[tikv]|table:t|keep order:false
RS:IndexReader|2.00|root||index:IndexRangeScan;└─IndexRangeScan|2.00|cop[tikv]|table:t, index:iab(a, b)|range:[NULL -inf,NULL 3), keep order:false
RS:IndexLookUp|1.00|root||;└─TableRowIDScan(Probe)|1.00|cop[tikv]|table:t|keep order:false;├─IndexRangeScan(Build)|1.00|cop[tikv]|table:t, index:ia(a)|range:[NULL,0), keep order:false
