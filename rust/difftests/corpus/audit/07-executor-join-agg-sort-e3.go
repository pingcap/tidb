-- gorun 2d5f0e4a879e
OK
OK
RS:  └─HashAgg_5|1.00|cop[tikv]||funcs:sum(mul(test.s.d, 1e+308))->Column#8;HashAgg_11|1.00|root||funcs:sum(Column#8)->Column#7;└─TableFullScan_10|10000.00|cop[tikv]|table:s|keep order:false, stats:pseudo;└─TableReader_12|1.00|root||data:HashAgg_5
RS:TableReader_7|8000.00|root||data:Selection_6;└─Selection_6|8000.00|cop[tikv]||gt(cast(cast(test.s.c, json BINARY), json BINARY), cast(1, json BINARY));└─TableFullScan_5|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo
