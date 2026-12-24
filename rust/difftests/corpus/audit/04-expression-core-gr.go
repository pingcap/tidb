-- gorun 2d5f0e4a879e
OK
OK
RS:1|<nil>|3|0|1;1|x|1|0|0;1|y|2|0|0;2|<nil>|9|0|1;2|X|6|0|0;2|x|3|0|0;<nil>|<nil>|21|1|1;<nil>|<nil>|5|0|0;<nil>|<nil>|9|0|1;<nil>|x|4|0|0
RS:1|<nil>|3|1|2;1|x|1|0|0;1|y|2|0|0;2|<nil>|9|1|2;2|X|6|0|0;2|x|3|0|0;<nil>|<nil>|21|3|3;<nil>|<nil>|5|0|0;<nil>|<nil>|9|1|2;<nil>|x|4|0|0
RS:1|<nil>|3;2|<nil>|9;<nil>|<nil>|9
RS:<nil>|<nil>|1;<nil>|<nil>|2;<nil>|<nil>|6;<nil>|x|1
RS:2|<nil>|3|0;2|x|1|0;2|y|2|0;3|<nil>|9|0;3|X|6|0;3|x|3|0;<nil>|<nil>|21|1;<nil>|<nil>|5|0;<nil>|<nil>|9|0;<nil>|x|4|0
ERR: 3602 Argument #0 of GROUPING function is not in GROUP BY
ERR: 1111 Invalid use of group function
ERR: 1111 Invalid use of group function
RS:1|<nil>|<nil>|4.00|3;1|x|1|1.50|0;1|x|<nil>|1.50|1;1|y|2|2.50|0;1|y|<nil>|2.50|1;2|<nil>|<nil>|6.00|3;2|X|6|6.00|0;2|X|<nil>|6.00|1;2|x|3|<nil>|0;2|x|<nil>|<nil>|1;<nil>|<nil>|5|5.00|0;<nil>|<nil>|<nil>|19.00|7;<nil>|<nil>|<nil>|5.00|1;<nil>|<nil>|<nil>|9.00|3;<nil>|x|4|4.00|0;<nil>|x|<nil>|4.00|1
RS:0;0;0;0;0;0;27;27;27;63;9;9;9;9;9;9
RS:1|1|3;1|1|3;2|2|9;2|2|9;<nil>|<nil>|21;<nil>|<nil>|9;<nil>|<nil>|9
RS:1|2|2|4.00;2|2|2|6.00;<nil>|1|2|9.00;<nil>|3|6|19.00
RS:<nil>|0;<nil>|1;X|0;Y|0
RS:1|<nil>|6;1|x|6;1|y|6;2|<nil>|18;2|X|18;2|x|18;<nil>|<nil>|39;<nil>|<nil>|39;<nil>|<nil>|39;<nil>|x|39
RS:1|<nil>|3;1|x|1;1|y|2;2|<nil>|8;2|X|7;2|x|3;<nil>|<nil>|10;<nil>|<nil>|6;<nil>|<nil>|8;<nil>|x|5
RS:1;2;<nil>
RS:1|x|1;1|y|2;2|X|6;2|x|3;<nil>|<nil>|21;<nil>|<nil>|5;<nil>|<nil>|5;<nil>|X|6;<nil>|x|4;<nil>|x|8;<nil>|y|2
RS:1|2.000000|y|x|1,2;2|6.000000|x|X|3,6;<nil>|3.800000|y|X|1,2,3,4,5,6;<nil>|4.500000|x|x|4,5
RS:1|3;<nil>|3
RS:1|<nil>|1;1|x|1;<nil>|<nil>|1
RS:
RS:1|3;2|9;<nil>|9;all|21
RS:2;<nil>;<nil>
RS:1|1;2|2;<nil>|<nil>;<nil>|<nil>
RS:0|1;0|2;1|<nil>;1|<nil>
RS:1|3;2|9;T|21;T|9
RS:        └─TableReader_19|10000.00|root||data:TableFullScan_18;      └─Projection_17|10000.00|root||test.t.c, test.t.a->Column#7, test.t.b->Column#8;    └─Expand_15|10000.00|root||level-projection:[test.t.c, <nil>->Column#7, <nil>->Column#8, 0->gid],[test.t.c, Column#7, <nil>->Column#8, 1->gid],[test.t.c, Column#7, Column#8, 3->gid];  └─Projection_20|10000.00|root||cast(test.t.c, decimal(10,0) BINARY)->Column#17, Column#7->Column#18, Column#8->Column#19, gid->Column#20; schema: [test.t.c,Column#7,Column#8,gid];Projection_7|8000.00|root||Column#7->Column#12, Column#8->Column#13, Column#10->Column#14, grouping(gid)->Column#15;└─HashAgg_10|8000.00|root||group by:Column#18, Column#19, Column#20, funcs:sum(Column#17)->Column#10, funcs:firstrow(Column#18)->Column#7, funcs:firstrow(Column#19)->Column#8, funcs:firstrow(Column#20)->gid;└─TableFullScan_18|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:1|2;2|6;<nil>|2;<nil>|<nil>
RS:1|3;2|9;<nil>|1;<nil>|21;<nil>|9;X|1;x|1;x|1;x|1;y|1
RS:1|0|3;1|0|9;1|0|9;2|1|22
RS:1|21
RS:1|3;2|9;<nil>|21;<nil>|9
ERR: 1054 Unknown column 'z' in 'field list'
RS:1|<nil>;1|x;1|y;2|<nil>;2|X;2|x;<nil>|<nil>;<nil>|<nil>;<nil>|<nil>;<nil>|x
RS:1|<nil>|3;1|x|1;1|y|2;2|<nil>|9;2|X|6;2|x|3;<nil>|<nil>|21;<nil>|<nil>|5;<nil>|<nil>|9;<nil>|x|4
RS:1|<nil>|3;1|x|1;1|y|2;2|<nil>|9;2|X|6;2|x|3;<nil>|<nil>|21;<nil>|<nil>|5;<nil>|<nil>|9;<nil>|x|4
ERR: 3602 Argument 3 of GROUPING function is not in GROUP BY
ERR: 3602 Argument 1 of GROUPING function is not in GROUP BY
