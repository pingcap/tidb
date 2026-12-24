-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|0;2|2;3|3;<nil>|0
RS:1|0;2|2;3|3;<nil>|0
RS:1|2;2|1;3|2;<nil>|0
RS:1|2;2|1;3|2;<nil>|0
RS:1|0;2|2;3|3;<nil>|0
RS:1|0;2|1;3|2;<nil>|0
RS:1|0;2|1;3|2;<nil>|0
RS:1|0;2|2;3|3;<nil>|0
RS:1|0;2|4;3|7;<nil>|0
RS:1|<nil>;2|2;3|2;<nil>|<nil>
RS:2;3
RS:1|0;2|2;3|3;<nil>|0
RS:            └─Selection|80000000.00|cop[tikv]||lt(test.t.c, test.o.x);          └─TableReader|80000000.00|root||data:Selection;        └─ShuffleReceiver|8000.00|root||;      └─Sort|80000000.00|root||test.t.c, test.t.b;    └─Window|80000000.00|root||sum(cast(test.t.c, decimal(10,0) BINARY))->Column#24 over(partition by test.t.c order by test.t.b range between unbounded preceding and current row);  └─Shuffle|80000000.00|root||execution info: concurrency:5, data sources:[TableReader];Apply|10000.00|root||CARTESIAN left outer join, left side:TableReader;│ └─TableFullScan|10000.00|cop[tikv]|table:o|keep order:false, stats:pseudo;└─HashAgg(Probe)|10000.00|root||funcs:count(1)->Column#27;└─TableFullScan|100000000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;├─TableReader(Build)|10000.00|root||data:TableFullScan
OK
OK
OK
RS:<nil>|0|1
RS:0|1
RS:0|1;0|1;0|1
RS:0|<nil>
RS:0|1
RS:      └─Selection|2.50|cop[tikv]||eq(test.pr.b, Column#9);    └─TableReader|2.50|root||data:Selection;  └─Projection|2.50|root||1->Column#18;Apply|1.25|root||CARTESIAN left outer join, left side:HashJoin;│     └─TableFullScan|10000.00|cop[tikv]|table:pr|keep order:false, stats:pseudo;│   └─Selection|9990.00|cop[tikv]||not(isnull(test.pr.a));│ │   └─TableFullScan|10000.00|cop[tikv]|table:z|keep order:false, stats:pseudo;│ │ └─TableReader|10000.00|root||data:TableFullScan;│ └─TableReader(Probe)|9990.00|root||data:Selection;│ ├─HashAgg(Build)|1.00|root||funcs:count(1)->Column#9;└─MaxOneRow(Probe)|1.25|root||;└─TableFullScan|2500.00|cop[tikv]|table:y|keep order:false, stats:pseudo;├─HashJoin(Build)|1.25|root||right outer join, left side:TableReader, equal:[eq(test.pr.a, Column#9)]
