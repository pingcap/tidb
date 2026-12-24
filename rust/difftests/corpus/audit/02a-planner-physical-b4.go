-- gorun 2d5f0e4a879e
OK
OK
OK
RS:1|1|1|1
RS:1
RS:1|1|1|1
RS:1|1|1|1
RS:
RS:5|2|1|5
RS:5|2|1|5;6|1|2|6
RS:5|2|1|5
RS:1|1|1|1;2|1|1|2
RS:1|1|1|1
RS:1
RS:1
RS:1
RS:
RS:1|1|1|1;5|2|1|5
RS:1;5
OK
OK
OK
RS:9|1|1|9
RS:9|1|1|9
RS:9|1|1|9
RS:5|2|1|5;9|1|1|9
OK
OK
RS:1|1|1|1
RS:1|1|1|1
RS:1|1|1|1
RS:1
RS:1|1|1|1;5|2|1|5
RS:1|1|1|1;2|1|1|2;3|1|1|3;4|1|1|4;6|1|2|6;7|1|1|7;8|1|1|8
RS:1|1|1|1;2|1|1|2;3|1|1|3;4|1|1|4;6|1|2|6;7|1|1|7;8|1|1|8
OK
OK
OK
OK
RS:    ├─IndexRangeScan(Build)|2.00|cop[tikv]|table:n, index:b(b)|range:[3,3], keep order:false, stats:partial[v:unInitialized];    ├─IndexRangeScan(Build)|3.00|cop[tikv]|table:n, index:a(a)|range:[1,1], keep order:false, stats:partial[v:unInitialized];  └─IndexMerge|4.00|root||type: union;Limit|1.33|root||offset:0, count:2;└─Selection|1.33|root||gt(test.n.v, 2);└─TableRowIDScan(Probe)|4.00|cop[tikv]|table:n|keep order:false, stats:partial[v:unInitialized]
RS:3
RS:      ├─IndexRangeScan(Build)|2.00|cop[tikv]|table:n, index:b(b)|range:[3,3], keep order:false, stats:partial[v:unInitialized];      ├─IndexRangeScan(Build)|3.00|cop[tikv]|table:n, index:a(a)|range:[1,1], keep order:false, stats:partial[v:unInitialized];    └─IndexMerge|4.00|root||type: union;  └─Selection|1.33|root||gt(test.n.v, 2);StreamAgg|1.00|root||funcs:sum(Column#15)->Column#8;└─Projection|1.33|root||cast(test.n.c, decimal(10,0) BINARY)->Column#15;└─TableRowIDScan(Probe)|4.00|cop[tikv]|table:n|keep order:false, stats:partial[v:unInitialized]
RS:13
RS:6
RS:    ├─IndexRangeScan(Build)|2.00|cop[tikv]|table:n, index:b(b)|range:[3,3], keep order:false, stats:partial[v:unInitialized];    ├─IndexRangeScan(Build)|3.00|cop[tikv]|table:n, index:a(a)|range:[1,1], keep order:false, stats:partial[v:unInitialized];  └─IndexMerge|4.00|root||type: union;TopN|1.33|root||test.n.c, offset:0, count:2;└─Selection|1.33|root||gt(test.n.v, 2);└─TableRowIDScan(Probe)|4.00|cop[tikv]|table:n|keep order:false, stats:partial[v:unInitialized]
RS:2|1|2|2|2|3;5|3|3|5|5|4
RS:5|3|3|5|5|4;6|1|3|6|6|4
RS:1|1|1|1|1|2;2|1|2|2|2|3
RS:1|1|1|1|1|2;2|1|2|2|2|3
RS:5|3|3|5|5|4;6|1|3|6|6|4
RS:IndexMerge|2.00|root||type: union, limit embedded(offset:0, count:2);│ └─IndexRangeScan|1.00|cop[tikv]|table:n, index:b(b)|range:[3,3], keep order:true, desc;│ └─IndexRangeScan|1.50|cop[tikv]|table:n, index:a(a)|range:[1,1], keep order:true, desc;└─TableRowIDScan(Probe)|2.00|cop[tikv]|table:n|keep order:false;├─Limit(Build)|1.00|cop[tikv]||offset:0, count:2;├─Limit(Build)|1.50|cop[tikv]||offset:0, count:2
RS:IndexMerge|2.00|root||type: union, limit embedded(offset:0, count:2);│ └─IndexRangeScan|0.75|cop[tikv]|table:n, index:b(b)|range:[3,3], keep order:true;│ └─IndexRangeScan|1.87|cop[tikv]|table:n, index:ab(a, b)|range:[1,1], [2,2], keep order:true;└─TableRowIDScan(Probe)|2.00|cop[tikv]|table:n|keep order:false;├─Limit(Build)|0.75|cop[tikv]||offset:0, count:2;├─Limit(Build)|1.87|cop[tikv]||offset:0, count:2
RS:1|1|1|1|1|2;3|2|1|3|3|2
RS:1;1;2;2
