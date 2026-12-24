-- gorun 2d5f0e4a879e
OK
OK
OK
RS:<nil>|0|1
RS:<nil>|0|1
RS:<nil>|0|0
RS:<nil>|0|0
RS:<nil>|<nil>|0
RS:      └─Selection|2.50|cop[tikv]||eq(test.pr.b, Column#10);    └─TableReader|2.50|root|partition:all|data:Selection;  └─Projection|2.50|root||1->Column#21;Apply|1.25|root||CARTESIAN left outer join, left side:HashJoin;│     └─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;│   └─Selection|9990.00|cop[tikv]||not(isnull(test.pr.a));│ │   └─TableFullScan|10000.00|cop[tikv]|table:z|keep order:false, stats:pseudo;│ │ └─TableReader|10000.00|root||data:TableFullScan;│ └─TableReader(Probe)|9990.00|root|partition:all|data:Selection;│ ├─HashAgg(Build)|1.00|root||funcs:count(1)->Column#10;└─MaxOneRow(Probe)|1.25|root||;└─TableFullScan|2500.00|cop[tikv]|table:p|keep order:false, stats:pseudo;├─HashJoin(Build)|1.25|root||right outer join, left side:TableReader, equal:[eq(test.pr.a, Column#10)]
