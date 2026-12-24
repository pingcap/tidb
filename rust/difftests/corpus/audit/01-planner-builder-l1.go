-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1|1|11;2|2|2|20;3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|11;2|2|2|20;3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|2;2|2|2|1;3|<nil>|3|0;4|4|<nil>|0
RS:1|1|1|2;2|2|2|1;3|<nil>|3|0;4|4|<nil>|0
RS:1|1|1|2;2|2|2|1;3|<nil>|3|0;4|4|<nil>|0
RS:3|<nil>|3|0;4|4|<nil>|0
RS:1|1|1|<nil>;2|2|2|<nil>;3|<nil>|3|0;4|4|<nil>|0
RS:3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|2|11|5;2|2|2|1|20|5;3|<nil>|3|0|<nil>|5;4|4|<nil>|0|<nil>|5
RS:1|1|1|3;2|2|2|2;3|<nil>|3|1;4|4|<nil>|1
RS:3|<nil>|3|0;4|4|<nil>|0
RS:1|1|1|50;2|2|2|50;3|<nil>|3|50;4|4|<nil>|50
RS:1|1|1|11;2|2|2|20;3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|11;2|2|2|20
RS:1|1|1|11;2|2|2|20;3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|11|1;2|2|2|20|1;3|<nil>|3|<nil>|0;4|4|<nil>|<nil>|0
RS:1|1|1|11;2|2|2|20;3|<nil>|3|<nil>;4|4|<nil>|<nil>
RS:1|1|1|50;2|2|2|50;3|<nil>|3|50;4|4|<nil>|50
RS:  │   └─TableFullScan|cop[tikv]|table:t2|keep order:false, stats:pseudo;  │ └─Selection|cop[tikv]||not(isnull(test.t2.a));  └─TableReader(Probe)|root||data:TableFullScan;  ├─TableReader(Build)|root||data:Selection;HashAgg|root||group by:test.t1.a, funcs:firstrow(test.t1.a)->test.t1.a, funcs:firstrow(test.t1.b)->test.t1.b, funcs:firstrow(test.t1.c)->test.t1.c, funcs:max(test.t2.d)->Column;└─HashJoin|root||left outer join, left side:TableReader, equal:[eq(test.t1.a, test.t2.a)];└─TableFullScan|cop[tikv]|table:t1|keep order:false, stats:pseudo
RS:    └─StreamAgg|cop[tikv]||funcs:count(1)->Column;  └─IndexReader|root||index:StreamAgg;Apply|root||CARTESIAN inner join;│ └─TableFullScan|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─IndexRangeScan|cop[tikv]|table:t2, index:a(a)|range: decided by [eq(test.t2.a, test.t1.a)], keep order:false, stats:pseudo;└─StreamAgg(Probe)|root||funcs:count(Column)->Column;├─TableReader(Build)|root||data:TableFullScan
RS:1|1|1|10;2|2|2|20
RS:1|1|1|11;2|2|2|20
RS:1|1|1|1;2|2|2|2
RS:1|1|1|1|10;1|1|1|2|11;2|2|2|1|20
RS:1|11;2|20;3|<nil>;4|<nil>
RS:1|2;2|1;3|0;4|0
RS:3;4
RS:3;4
