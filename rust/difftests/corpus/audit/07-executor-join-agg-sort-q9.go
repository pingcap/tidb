-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1;2;3;4
RS:1;2;3;4
RS:1;3
RS:1;3
RS:HashJoin_11|9990.00|root||inner join, equal:[eq(test.p.s, test.r.c)];│     └─IndexFullScan_50|9990.00|cop[tikv]|table:r, index:kc(c)|keep order:true, stats:pseudo;│   └─StreamAgg_43|7992.00|cop[tikv]||group by:test.r.c, ;│ └─IndexReader_52|7992.00|root||index:StreamAgg_43;└─IndexFullScan_25|9990.00|cop[tikv]|table:p, index:ks(s)|keep order:false, stats:pseudo;└─IndexReader_26(Probe)|9990.00|root||index:IndexFullScan_25;├─StreamAgg_51(Build)|7992.00|root||group by:test.r.c, funcs:firstrow(test.r.c)->test.r.c
RS:1;3
RS:HashJoin_12|9990.00|root||inner join, equal:[eq(test.p.s, test.r.c)];│     └─IndexFullScan_51|9990.00|cop[tikv]|table:r, index:kc(c)|keep order:true, stats:pseudo;│   └─StreamAgg_44|7992.00|cop[tikv]||group by:test.r.c, ;│ └─IndexReader_53|7992.00|root||index:StreamAgg_44;└─IndexFullScan_26|9990.00|cop[tikv]|table:p, index:ks(s)|keep order:false, stats:pseudo;└─IndexReader_27(Probe)|9990.00|root||index:IndexFullScan_26;├─StreamAgg_52(Build)|7992.00|root||group by:test.r.c, funcs:firstrow(test.r.c)->test.r.c
OK
RS:1;3
RS:1;3
OK
OK
RS:1;2;3;4
RS:  │ └─IndexFullScan_37|9990.00|cop[tikv]|table:r, index:kc(c)|keep order:false, stats:pseudo;  └─IndexReader_33(Probe)|9990.00|root||index:IndexFullScan_32;  ├─IndexReader_38(Build)|9990.00|root||index:IndexFullScan_37;HashAgg_14|7992.00|root||group by:test.p.id, funcs:firstrow(test.p.id)->test.p.id;└─HashJoin_18|12487.50|root||inner join, equal:[eq(test.p.s, test.r.c)];└─IndexFullScan_32|9990.00|cop[tikv]|table:p, index:ks(s)|keep order:false, stats:pseudo
RS:1;2;3;4
RS:1;2;3;4
RS:  │ └─IndexFullScan_37|9990.00|cop[tikv]|table:r, index:kc(c)|keep order:false, stats:pseudo;  └─IndexReader_33(Probe)|9990.00|root||index:IndexFullScan_32;  ├─IndexReader_38(Build)|9990.00|root||index:IndexFullScan_37;HashAgg_14|7992.00|root||group by:test.p.id, funcs:firstrow(test.p.id)->test.p.id;└─HashJoin_18|12487.50|root||inner join, equal:[eq(test.p.s, test.r.c)];└─IndexFullScan_32|9990.00|cop[tikv]|table:p, index:ks(s)|keep order:false, stats:pseudo
RS:1;2;3;4
