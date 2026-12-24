-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1|1;2|2;3|3
RS:      └─Selection|1.00|cop[tikv]||not(isnull(test.t1.a));    │ └─CTETable|1.00|root||Scan on CTE_0;    └─IndexReader(Probe)|1.00|root||index:Selection;    ├─Selection(Build)|0.80|root||lt(Column#3, 4), not(isnull(Column#3));  └─IndexJoin|1.00|root||inner join, inner:IndexReader, outer key:Column#3, inner key:test.t1.a, equal cond:eq(Column#3, test.t1.a);CTEFullScan|2.00|root|CTE:c|data:CTE_0;CTE_0|2.00|root||Recursive CTE;│ └─TableDual|1.00|root||rows:1;└─IndexRangeScan|1.00|cop[tikv]|table:t1, index:ia(a)|range: decided by [eq(test.t1.a, Column#3)], keep order:false, stats:pseudo;└─Projection(Recursive Part)|1.00|root||cast(plus(test.t1.a, 1), bigint(1) BINARY)->Column#9;├─Projection(Seed Part)|1.00|root||1->Column#2
RS:1;2;3;4
RS:      └─Selection|9990.00|cop[tikv]||not(isnull(test.o.k));    │     └─TableFullScan|10000.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;    │   └─Selection|9980.01|cop[tikv]||not(isnull(test.t1.a)), not(isnull(test.t1.b));    │ │ └─CTETable|1.00|root||Scan on CTE_0;    │ └─TableReader(Probe)|9980.01|root||data:Selection;    │ ├─Selection(Build)|0.80|root||lt(Column#19, 4), not(isnull(Column#19));    └─TableReader(Probe)|9990.00|root||data:Selection;    ├─HashJoin(Build)|1.00|root||inner join, equal:[eq(test.t1.b, Column#19)];  └─HashJoin|1.25|root||inner join, equal:[eq(test.o.k, test.t1.a)];CTEFullScan|2.25|root|CTE:c|data:CTE_0;CTE_0|2.25|root||Recursive CTE;│ └─TableDual|1.00|root||rows:1;└─Projection(Recursive Part)|1.25|root||cast(plus(test.o.k, 1), bigint(1) BINARY)->Column#21;└─TableFullScan|10000.00|cop[tikv]|table:o|keep order:false, stats:pseudo;├─Projection(Seed Part)|1.00|root||1->Column#10
RS:1;2;3;4
