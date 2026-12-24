-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
RS:11|1|c;13|1|h;1|1|a;21|1|e;22|9|f;3|1|g
RS:2|9|2;6|6|6
RS:2|9|2;3|3|3;6|6|6;7|7|7
RS:2|2|2;6|6|6
OK
OK
OK
RS:  ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p2, index:a(a)|range:[6,6], keep order:false, stats:pseudo;  ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p2, index:b(b)|range:[2,2], keep order:false, stats:pseudo;PartitionUnion|59.97|root||;│ └─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p0|keep order:false, stats:pseudo;│ └─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p1|keep order:false, stats:pseudo;│ ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p0, index:a(a)|range:[6,6], keep order:false, stats:pseudo;│ ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p0, index:b(b)|range:[2,2], keep order:false, stats:pseudo;│ ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p1, index:a(a)|range:[6,6], keep order:false, stats:pseudo;│ ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p1, index:b(b)|range:[2,2], keep order:false, stats:pseudo;└─IndexMerge|19.99|root||type: union;└─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p2|keep order:false, stats:pseudo;├─IndexMerge|19.99|root||type: union;├─IndexMerge|19.99|root||type: union
OK
OK
OK
OK
OK
RS:    ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p2, index:a(a)|range:[6,6], keep order:false, stats:pseudo;    ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p2, index:b(b)|range:[2,2], keep order:false, stats:pseudo;  └─IndexMerge|19.99|root||type: union;PartitionUnion|59.97|root||;│   └─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p0|keep order:false, stats:pseudo;│   └─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p1|keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p0, index:a(a)|range:[6,6], keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p0, index:b(b)|range:[2,2], keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p1, index:a(a)|range:[6,6], keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:q, partition:p1, index:b(b)|range:[2,2], keep order:false, stats:pseudo;│ └─IndexMerge|19.99|root||type: union;│ └─IndexMerge|19.99|root||type: union;└─TableRowIDScan(Probe)|19.99|cop[tikv]|table:q, partition:p2|keep order:false, stats:pseudo;└─UnionScan|19.99|root||or(eq(test.q.a, 6), eq(test.q.b, 2));├─UnionScan|19.99|root||or(eq(test.q.a, 6), eq(test.q.b, 2));├─UnionScan|19.99|root||or(eq(test.q.a, 6), eq(test.q.b, 2))
RS:11|1|c;13|1|h;1|1|a;21|1|e;22|9|f;3|1|g
RS:2|9|2;6|6|6
RS:2|9|2;3|3|3;6|6|6;7|7|7
RS:6|6|6;7|7|7
RS:1|1|1;7|7|7
RS:2|2|2;6|6|6
RS:6|6|6
RS:6
OK
RS:1|1|1;2|9|100;3|3|3;4|4|4;5|5|5;6|6|100;7|7|7
OK
RS:11|1|c;1|1|a;21|1|e;22|4|f
RS:2|2|2;5|5|5
ERR: 1146 Table 'information_schema.storage_class_transitions' doesn't exist
