-- gorun 2d5f0e4a879e
OK
OK
RS:      └─Selection|80000000.00|cop[tikv]||ge(test.t.a, test.t.a);    └─TableReader|80000000.00|root||data:Selection;  └─HashAgg|10000.00|root||group by:test.t.c, funcs:count(distinct test.t.b)->Column#16;Apply|10000.00|root||CARTESIAN left outer join, left side:TableReader;│ └─TableFullScan|10000.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─Limit(Probe)|10000.00|root||offset:0, count:1;└─TableFullScan|100000000.00|cop[tikv]|table:t2|keep order:false, stats:pseudo;├─TableReader(Build)|10000.00|root||data:TableFullScan
RS:1|5;2|4;3|3;4|2;5|1
RS:1;2;3;4
RS:1|15;2|14;3|12;4|9;5|5
RS:1|15;2|14;3|12;4|9;5|5
