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
OK
OK
OK
OK
OK
RS:1|3;2|2;3|0;4|0;5|5
RS:        └─TableRowIDScan(Probe)|25.35|cop[tikv]|table:t2|keep order:false;        ├─Selection(Build)|25.35|cop[tikv]||not(isnull(test.t2.a));      │   └─TableFullScan|25.00|cop[tikv]|table:t1|keep order:false;      │ └─Selection|25.00|cop[tikv]||not(isnull(test.t1.a));      └─IndexLookUp(Probe)|25.35|root||;      ├─TableReader(Build)|25.00|root||data:Selection;    └─IndexHashJoin|25.35|root||inner join, inner:IndexLookUp, outer key:test.t1.a, inner key:test.t2.a, equal cond:eq(test.t1.a, test.t2.a), other cond:gt(plus(test.t1.b, test.t2.b), test.o.c);  │ └─TableFullScan|5.00|cop[tikv]|table:o|keep order:true;  └─StreamAgg(Probe)|5.00|root||funcs:count(1)->Column#21;  ├─TableReader(Build)|5.00|root||data:TableFullScan;Projection|5.00|root||test.o.id, Column#21;│ └─IndexRangeScan|25.35|cop[tikv]|table:t2, index:a(a)|range: decided by [eq(test.t2.a, test.t1.a)], keep order:false;└─Apply|5.00|root||CARTESIAN left outer join, left side:TableReader
RS:1|3;2|1;3|0;4|0;5|5
OK
RS:1|3|1;2|5|2;5|0|5
RS:1|4;2|<nil>;5|10
RS:1|1;2|0;5|4
RS:1|4;2|<nil>;5|10
RS:      │   └─TableFullScan|5.00|cop[tikv]|table:t1|keep order:false;      │ └─Selection|5.00|cop[tikv]||not(isnull(test.t1.b));      └─TableReader(Probe)|5.00|root||data:TableFullScan;      ├─TableReader(Build)|5.00|root||data:Selection;    └─HashJoin|25.00|root||CARTESIAN left outer join, left side:TableReader, other cond:gt(test.t1.b, test.o.c);  └─Projection|25.00|root||test.o.id->Column#10, cast(test.t1.b, decimal(10,0) BINARY)->Column#11;Sort|5.00|root||test.o.id;└─HashAgg|5.00|root||group by:Column#10, funcs:firstrow(Column#10)->test.o.id, funcs:sum(Column#11)->Column#9;└─TableFullScan|5.00|cop[tikv]|table:o|keep order:false
