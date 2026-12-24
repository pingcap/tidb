-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:1|10|1;2|5|3;3|1|5
RS:Sort|3.00|root||test.t.b;└─Batch_Point_Get|3.00|root|table:t, index:iab(a, b)|keep order:false, desc:false
RS:3|1|5
RS:1|10|1
RS:1|10|1;2|5|3;3|1|5
RS:TableReader|3.00|root||data:TableRangeScan;└─TableRangeScan|3.00|cop[tikv]|table:c|range:[1 10,1 10], [2 5,2 5], [3 1,3 1], keep order:true
RS:3|1|5
RS:2|5|3
RS:Batch_Point_Get|2.00|root|table:t, index:uc(c)|keep order:false, desc:false
RS:1|1|10|1;2|1|20|2
RS:
RS:Point_Get|1.00|root|table:t|handle:1
RS:
RS:Point_Get|1.00|root|table:t, index:uc(c)|
RS:Point_Get|1.00|root|table:t, index:uc(c)|
RS:  ├─IndexRangeScan(Build)|1.00|cop[tikv]|table:t, index:uc(c)|range:[1,1], keep order:false;Projection|1.00|root||isnull(test.t._tidb_commit_ts)->Column#6, test.t.a;└─IndexLookUp|1.00|root||;└─TableRowIDScan(Probe)|1.00|cop[tikv]|table:t|keep order:false
RS:0|1
RS:0|1;0|1
RS:0|1
RS:0|2;0|2;0|3;0|3
RS:
RS:TableDual|0.00|root||rows:0
RS:TableDual|0.00|root||rows:0
RS:TableDual|0.00|root||rows:0
RS:Warning|1292|Truncated incorrect DOUBLE value: 'a'
RS:TableDual|0.00|root||rows:0
RS:IndexReader|8.00|root||index:IndexFullScan;└─IndexFullScan|8.00|cop[tikv]|table:t, index:iab(a, b)|keep order:false
RS:TableDual|0.00|root||rows:0
RS:TableDual|0.00|root||rows:0
OK
OK
OK
OK
RS:    └─TableReader|10000.00|root||data:TableFullScan;  │ └─IndexFullScan|9990.00|cop[tikv]|table:r, index:a(a)|keep order:true, stats:pseudo;  └─Sort(Probe)|10000.00|root||test.l.a;  ├─IndexReader(Build)|9990.00|root||index:IndexFullScan;Sort|12487.50|root||test.l.b;└─MergeJoin|12487.50|root||left outer join, left side:Sort, left key:test.l.a, right key:test.r.a;└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:
RS:        └─TopN|1.00|cop[tikv]||test.l.b, offset:0, count:1;      └─TableReader|1.00|root||data:TopN;    └─TopN|1.00|root||test.l.b, offset:0, count:1;  │ └─IndexFullScan|9990.00|cop[tikv]|table:r, index:a(a)|keep order:true, stats:pseudo;  └─Sort(Probe)|1.00|root||test.l.a;  ├─IndexReader(Build)|9990.00|root||index:IndexFullScan;TopN|1.00|root||test.l.b, offset:0, count:1;└─MergeJoin|1.25|root||left outer join, left side:Sort, left key:test.l.a, right key:test.r.a;└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:
OK
OK
OK
OK
