-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
RS:<nil>|<nil>|10|3;<nil>|<nil>|11|18446744073709551615;<nil>|<nil>|12|<nil>;<nil>|<nil>|13|2;<nil>|<nil>|14|18446744073709551615;<nil>|<nil>|15|2;<nil>|<nil>|16|<nil>;<nil>|<nil>|17|2;<nil>|<nil>|18|2;<nil>|<nil>|19|1;<nil>|<nil>|1|3;<nil>|<nil>|20|18446744073709551615;<nil>|<nil>|21|1;<nil>|<nil>|22|3;<nil>|<nil>|23|2;<nil>|<nil>|24|2;<nil>|<nil>|25|18446744073709551615;<nil>|<nil>|2|1;<nil>|<nil>|3|18446744073709551615;<nil>|<nil>|4|2;<nil>|<nil>|5|<nil>;<nil>|<nil>|6|3;<nil>|<nil>|7|2;<nil>|<nil>|8|18446744073709551615;<nil>|<nil>|9|3
OK
OK
OK
OK
OK
OK
RS:13;14
RS:    └─TableReader_46|25.00|root||data:TableFullScan_45;  │   └─TableFullScan_35|20.00|cop[tikv]|table:y|keep order:false;  │ └─TableReader_36|20.00|root||data:TableFullScan_35;  └─Projection_44(Probe)|25.00|root||test.t1.id, test.t1.d, cast(test.t1.a, double BINARY)->Column#24;  ├─Projection_34(Build)|20.00|root||cast(test.t2.u, decimal(20,0) UNSIGNED BINARY)->Column#23, cast(test.t2.s, double BINARY)->Column#25;HashAgg_16|25.00|root||group by:test.t1.id, funcs:firstrow(test.t1.id)->test.t1.id;└─HashJoin_21|100.00|root||inner join, equal:[eq(Column#23, test.t1.d) eq(Column#25, Column#24)];└─TableFullScan_45|25.00|cop[tikv]|table:x|keep order:false
RS:13;14
