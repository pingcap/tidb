-- gorun 2d5f0e4a879e
OK
OK
RS:Point_Get_1|1.00|root|table:p, partition:p0|handle:3
RS:HashJoin_10|12487.50|root||left outer join, left side:TableReader_19, equal:[eq(test.t.a, test.t.b)], left cond:[gt(test.t.c, b)];│   └─IndexFullScan_23|10000.00|cop[tikv]|table:t2, index:iab(a, b)|keep order:false, stats:pseudo;│ └─Selection_24|9990.00|cop[tikv]||not(isnull(test.t.b));└─TableFullScan_18|10000.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─TableReader_19(Probe)|10000.00|root||data:TableFullScan_18;├─IndexReader_25(Build)|9990.00|root||index:Selection_24
RS:TableReader_7|3333.33|root|partition:all|data:Selection_6;└─Selection_6|3333.33|cop[tikv]||gt(test.p.a, 1);└─TableFullScan_5|10000.00|cop[tikv]|table:p|keep order:false, stats:pseudo
RS:    └─Selection_18|3330.00|cop[tikv]||gt(test.t.b, 1);  └─CTEFullScan_38|3330.00|root|CTE:x AS x1|data:CTE_0;  └─Projection_13|3330.00|cop[tikv]||test.t.a;CTE_0|3330.00|root||Non-Recursive CTE;HashJoin_23|3330.00|root||inner join, equal:[eq(test.t.a, test.t.a)];│ └─CTEFullScan_44|3330.00|root|CTE:x AS x2|data:CTE_0;└─IndexFullScan_17|9990.00|cop[tikv]|table:t, index:iab(a, b)|keep order:false, stats:pseudo;└─IndexReader_19(Seed Part)|3330.00|root||index:Projection_13;└─Selection_37(Probe)|2664.00|root||not(isnull(test.t.a));├─Selection_43(Build)|2664.00|root||not(isnull(test.t.a))
