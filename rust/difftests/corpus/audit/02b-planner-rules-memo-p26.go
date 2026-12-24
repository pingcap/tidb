-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:1
RS:1
RS:1;2
RS:1;2
RS:8
RS:16
RS:4
RS:4
RS:          └─TableRowIDScan(Probe)|12487.50|cop[tikv]|table:u|keep order:false, stats:pseudo;          ├─Selection(Build)|12487.50|cop[tikv]||not(isnull(test.s.a));        │ └─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;        └─IndexLookUp(Probe)|12487.50|root||;        ├─TableReader(Build)|10000.00|root||data:TableFullScan;      └─IndexHashJoin|12487.50|root||left outer join, inner:IndexLookUp, left side:TableReader, outer key:test.w.id, inner key:test.s.a, equal cond:eq(test.w.id, test.s.a);    └─HashAgg|8000.00|root||group by:test.w.id, funcs:firstrow(test.w.c)->test.w.c, funcs:min(test.s.b)->Column#8;  └─Selection|6400.00|root||gt(test.w.c, Column#8);CTE_0|6400.00|root||Non-Recursive CTE;MergeJoin|40960000.00|root||inner join;│ └─IndexRangeScan|12500.00|cop[tikv]|table:u, index:a(a)|range: decided by [eq(test.s.a, test.w.id)], keep order:false, stats:pseudo;└─CTEFullScan(Probe)|6400.00|root|CTE:x AS y|data:CTE_0;└─Projection(Seed Part)|6400.00|root||1->Column#9;├─CTEFullScan(Build)|6400.00|root|CTE:x AS z|data:CTE_0
OK
RS:        │   └─TableFullScan|10000.00|cop[tikv]|table:u|keep order:false, stats:pseudo;        │ └─Selection|9990.00|cop[tikv]||not(isnull(test.s.a));        └─TableReader(Probe)|10000.00|root||data:TableFullScan;        ├─TableReader(Build)|9990.00|root||data:Selection;      └─HashJoin|12487.50|root||left outer join, left side:TableReader, equal:[eq(test.w.id, test.s.a)];    └─HashAgg|8000.00|root||group by:test.w.id, funcs:firstrow(test.w.c)->test.w.c, funcs:min(test.s.b)->Column#8;  └─Selection|6400.00|root||gt(test.w.c, Column#8);CTE_0|6400.00|root||Non-Recursive CTE;HashJoin|40960000.00|root||CARTESIAN inner join;└─CTEFullScan(Probe)|6400.00|root|CTE:x AS y|data:CTE_0;└─Projection(Seed Part)|6400.00|root||1->Column#9;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;├─CTEFullScan(Build)|6400.00|root|CTE:x AS z|data:CTE_0
