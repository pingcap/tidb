-- gorun 2d5f0e4a879e
OK
OK
OK
RS:    └─Selection|250.00|cop[tikv]||like(test.s3.d, "A%", 92);  └─Projection|250.00|cop[tikv]||test.s3.a;PartitionUnion|500.00|root||;│     └─TableFullScan|10000.00|cop[tikv]|table:x, partition:p0|keep order:false, stats:pseudo;│   └─Selection|250.00|cop[tikv]||like(test.s3.d, "A%", 92);│ └─Projection|250.00|cop[tikv]||test.s3.a;└─TableFullScan|10000.00|cop[tikv]|table:x, partition:p1|keep order:false, stats:pseudo;└─TableReader|250.00|root||data:Projection;├─TableReader|250.00|root||data:Projection
RS:
RS:    └─Selection(Probe)|250.00|cop[tikv]||like(test.s3.d, "A%", 92);    ├─IndexFullScan(Build)|10000.00|cop[tikv]|table:x, partition:p1, index:ia(a)|keep order:false, stats:pseudo;  └─IndexLookUp|250.00|root||;PartitionUnion|500.00|root||;│     └─TableRowIDScan|10000.00|cop[tikv]|table:x, partition:p0|keep order:false, stats:pseudo;│   └─Selection(Probe)|250.00|cop[tikv]||like(test.s3.d, "A%", 92);│   ├─IndexFullScan(Build)|10000.00|cop[tikv]|table:x, partition:p0, index:ia(a)|keep order:false, stats:pseudo;│ └─IndexLookUp|250.00|root||;└─Projection|250.00|root||test.s3.a;└─TableRowIDScan|10000.00|cop[tikv]|table:x, partition:p1|keep order:false, stats:pseudo;├─Projection|250.00|root||test.s3.a
RS:  └─Selection(Probe)|250.00|cop[tikv]||like(test.s3.d, "A%", 92);  ├─IndexFullScan(Build)|10000.00|cop[tikv]|table:x, partition:p0, index:ia(a)|keep order:false, stats:pseudo;Projection|250.00|root||test.s3.a;└─IndexLookUp|250.00|root||;└─TableRowIDScan|10000.00|cop[tikv]|table:x, partition:p0|keep order:false, stats:pseudo
RS:  └─Selection|10.00|cop[tikv]||eq(test.s3.a, 1);PartitionUnion|20.00|root||;│   └─TableFullScan|10000.00|cop[tikv]|table:x, partition:p0|keep order:false, stats:pseudo;│ └─Selection|10.00|cop[tikv]||eq(test.s3.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:x, partition:p1|keep order:false, stats:pseudo;└─TableReader|10.00|root||data:Selection;├─TableReader|10.00|root||data:Selection
OK
RS:
