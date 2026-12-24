-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1|1|1|3;1|2|2|2|3;1|3|3|2|3;2|<nil>|<nil>|<nil>|<nil>;3|4|1|5|1
RS:1|1|1|1|3;1|2|2|2|3;1|3|3|2|3;2|<nil>|<nil>|<nil>|<nil>;3|4|1|5|1
RS:1|1|1;1|2|2;1|3|2;3|4|5
RS:1|4|5;3|4|5
OK
OK
RS:        ├─IndexRangeScan(Build)|10000.00|cop[tikv]|table:t2, index:ig(g)|range: decided by [eq(test.t2.g, test.t1.g)], keep order:false, stats:pseudo;      └─IndexLookUp|10000.00|root||;    └─UnionScan|10000.00|root||;  └─Projection|10000.00|root||test.t2.id, test.t2.a, test.t2.d, test.t2.g;IndexJoin|10000.00|root||left outer join, inner:Selection, left side:IndexReader, outer key:test.t1.g, inner key:test.t2.g, equal cond:eq(test.t1.g, test.t2.g);│ └─IndexFullScan|10000.00|cop[tikv]|table:t1, index:ig(g)|keep order:false, stats:pseudo;└─Selection(Probe)|10000.00|root||not(isnull(test.t2.g));└─TableRowIDScan(Probe)|10000.00|cop[tikv]|table:t2|keep order:false, stats:pseudo;├─IndexReader(Build)|10000.00|root||index:IndexFullScan
RS:1|10|1|2|3;1|1|1|1|3;1|2|2|2|3;1|3|3|2|3;2|12|1|9|2;3|4|1|5|1
RS:1|10|1|2|3;1|1|1|1|3;1|2|2|2|3;1|3|3|2|3;2|12|1|9|2;3|4|1|5|1
RS:1|10|2;1|1|1;1|2|2;1|3|2;2|12|9;3|4|5
RS:1|4|5;2|12|9;3|4|5
RS:1|4|1|0|5;2|12|1|1|9;3|4|1|0|5
RS:10|1|2|3;1|1|1|3;2|2|2|3;3|3|2|3
RS:10|2;1|1;2|2;3|2
RS:1|1|2|1|3
OK
