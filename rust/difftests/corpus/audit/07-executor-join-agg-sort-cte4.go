-- gorun 2d5f0e4a879e
RS:  └─Selection_14|0.80|root||lt(Column#5, 3);CTEFullScan_17|1.80|root|CTE:c|data:CTE_0;CTE_0|1.80|root||Recursive CTE;│ └─TableDual_12|1.00|root||rows:1;└─CTETable_15|1.00|root||Scan on CTE_0;└─Projection_13(Recursive Part)|0.80|root||cast(plus(Column#5, 1), bigint(1) BINARY)->Column#8, cast(Column#5, binary(0) BINARY)->Column#9;├─Projection_11(Seed Part)|1.00|root||1->Column#3, <nil>->Column#4
RS:1|1|<nil>|<nil>|q|2;2|0|0|x||1;3|0|0|x||1
RS:<nil>|1;|2
RS:1
RS:2
RS:1
