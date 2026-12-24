-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:          └─TableRowIDScan(Probe)|124875000.00|cop[tikv]|table:t2|keep order:false, stats:pseudo;          ├─Selection(Build)|124875000.00|cop[tikv]||not(isnull(test.t2.a));        │   └─TableFullScan|100000000.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;        │ └─Selection|99900000.00|cop[tikv]||not(isnull(test.t1.a));        └─IndexLookUp(Probe)|124875000.00|root||;        ├─TableReader(Build)|99900000.00|root||data:Selection;      └─IndexJoin|124875000.00|root||inner join, inner:IndexLookUp, outer key:test.t1.a, inner key:test.t2.a, equal cond:eq(test.t1.a, test.t2.a), other cond:gt(plus(test.t1.b, test.t2.b), test.o.c);    └─HashAgg|10000.00|root||funcs:count(1)->Column#21;  │ └─TableFullScan|10000.00|cop[tikv]|table:o|keep order:true, stats:pseudo;  └─MaxOneRow(Probe)|10000.00|root||;  ├─TableReader(Build)|10000.00|root||data:TableFullScan;Projection|10000.00|root||test.o.id, Column#21;│ └─IndexRangeScan|125000000.00|cop[tikv]|table:t2, index:a(a)|range: decided by [eq(test.t2.a, test.t1.a)], keep order:false, stats:pseudo;└─Apply|10000.00|root||CARTESIAN left outer join, left side:TableReader
RS:1|6;2|5;3|5;4|5;5|6
RS:1|3;2|2;3|0;4|0;5|5
RS:1|3;2|2;3|0;4|0;5|5
RS:3
RS:4
RS:1|31;2|25;3|<nil>;4|<nil>;5|34
RS:1|16;1|6;1|9;2|16;2|9;5|1;5|16;5|2;5|6;5|9
