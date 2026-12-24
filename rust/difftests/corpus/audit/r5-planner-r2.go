-- gorun 2d5f0e4a879e
OK
OK
OK
RS:1;3
RS:1;1.5
RS:1;15
RS:1;3
RS:1;3
RS:1|1|1|1;2|2|2|2;5|1|5|1
RS:1|1;2|2;5|1;<nil>|1;<nil>|5
RS:1|1;2|1;3|1;<nil>|3
RS:1|1|1|1;2|2|2|2;5|1|5|1
RS:2|2|2|2;<nil>|5|<nil>|5
RS:1|<nil>|0|1;1|a|0|1;2|<nil>|0|2;2|b|0|1;2|c|0|1;5|<nil>|0|1;5|<nil>|0|1;<nil>|<nil>|0|1;<nil>|<nil>|1|5;<nil>|a|0|1
RS:1|1;2|2
RS:a|1;b|2
RS:1|1|1|1;2|2|2|2;5|1|5|1
RS:25
RS:25
RS:25
RS:9
RS:25
RS:    └─IndexReader_28|10000.00|root||index:IndexFullScan_27;  └─CTEFullScan_58(Probe)|8000.00|root|CTE:c AS x|data:CTE_0;  └─Expand_22|10000.00|root||level-projection:[<nil>->Column#6, 0->gid],[Column#6, 1->gid];  ├─CTEFullScan_59(Build)|8000.00|root|CTE:c AS y|data:CTE_0; schema: [Column#6,gid];CTE_0|8000.00|root||Non-Recursive CTE;HashAgg_37|1.00|root||funcs:count(1)->Column#11;└─HashAgg_17(Seed Part)|8000.00|root||group by:Column#6, gid, funcs:firstrow(Column#6)->Column#6;└─HashJoin_40|64000000.00|root||CARTESIAN inner join;└─IndexFullScan_27|10000.00|cop[tikv]|table:t, index:a(a)|keep order:false, stats:pseudo
RS:1
RS:1
OK
RS:25
