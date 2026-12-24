-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
RS:        │ └─IndexRangeScan|1.25|cop[tikv]|table:t1, index:ia(a)|range: decided by [eq(test.t1.a, test.o.k)], keep order:false, stats:pseudo;        └─Selection(Probe)|1.25|cop[tikv]||not(isnull(test.t1.b));        ├─Selection(Build)|1.25|cop[tikv]||not(isnull(test.t1.a));      │ └─CTETable|9990.00|root||Scan on CTE_0;      └─IndexLookUp(Probe)|1.25|root||;      ├─Selection(Build)|7992.00|root||lt(Column#19, 4), not(isnull(Column#19));    │   └─TableFullScan|10000.00|cop[tikv]|table:o|keep order:false, stats:pseudo;    │ └─Selection|9990.00|cop[tikv]||not(isnull(test.o.k));    └─HashJoin(Probe)|9990.00|root||inner join, equal:[eq(test.t1.b, Column#19)];    ├─TableReader(Build)|9990.00|root||data:Selection;  └─IndexJoin|1.25|root||inner join, inner:HashJoin, outer key:test.o.k, inner key:test.t1.a, equal cond:eq(test.o.k, test.t1.a);CTEFullScan|2.25|root|CTE:c|data:CTE_0;CTE_0|2.25|root||Recursive CTE;│ └─TableDual|1.00|root||rows:1;└─Projection(Recursive Part)|1.25|root||cast(plus(test.o.k, 1), bigint(1) BINARY)->Column#21;└─TableRowIDScan|1.25|cop[tikv]|table:t1|keep order:false, stats:pseudo;├─Projection(Seed Part)|1.00|root||1->Column#10
RS:1;2;3;4
RS:1;2;3;4
