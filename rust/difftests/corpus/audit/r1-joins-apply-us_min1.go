-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:  ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:t2, index:ia(a)|range:[1,1], keep order:false, stats:pseudo;  ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:t2, index:ud(d, id)|range:[2.00,2.00], keep order:false, stats:pseudo;UnionScan|19.99|root||or(eq(test.t2.a, 1), eq(test.t2.d, 2));└─IndexMerge|19.99|root||type: union;└─TableRowIDScan(Probe)|19.99|cop[tikv]|table:t2|keep order:false, stats:pseudo
RS:10|1|2|2.00|3;11|5|5|2.00|10;12|1|1|9.00|2;1|1|2|1.00|3;2|2|1|2.00|3;3|3|0|2.00|3;4|1|0|5.00|1
RS:10|1|2|2.00|3;11|5|5|2.00|10;12|1|1|9.00|2;1|1|2|1.00|3;2|2|1|2.00|3;3|3|0|2.00|3;4|1|0|5.00|1
RS:7|14|25
RS:10|3;11|10;12|2;1|3;2|3;3|3;4|1
RS:10|1|2.00;11|5|2.00;12|1|9.00;1|1|1.00;2|2|2.00;3|3|2.00;4|1|5.00
RS:1|10|3;1|1|3;1|2|3;1|3|3;2|12|2;3|4|1
RS:1|10|3;1|1|3;1|2|3;1|3|3;2|12|2;3|4|1
RS:1|10|3;1|1|3;1|2|3;1|3|3;2|12|2;3|4|1
RS:    └─IndexReader|10000.00|root||index:IndexRangeScan;  └─UnionScan|10000.00|root||;IndexJoin|10000.00|root||left outer join, inner:Selection, left side:IndexReader, outer key:test.t1.g, inner key:test.t2.g, equal cond:eq(test.t1.g, test.t2.g);│ └─IndexFullScan|10000.00|cop[tikv]|table:t1, index:ig(g)|keep order:false, stats:pseudo;└─IndexRangeScan|10000.00|cop[tikv]|table:t2, index:ig(g)|range: decided by [eq(test.t2.g, test.t1.g)], keep order:false, stats:pseudo;└─Selection(Probe)|10000.00|root||not(isnull(test.t2.g));├─IndexReader(Build)|10000.00|root||index:IndexFullScan
RS:1|9;2|3;3|9
OK
OK
OK
RS:2|2|1|2.00|3;3|3|0|2.00|3;4|1|0|5.00|1
RS:3|6|7
OK
