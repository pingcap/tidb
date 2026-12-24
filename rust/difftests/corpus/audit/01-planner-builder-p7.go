-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
ERR: 1526 Table has no partition for value 18446744073709551615
ERR: 1526 Table has no partition for value from column_list
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.r.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0|data:Selection;└─Selection|3323.33|cop[tikv]||lt(test.r.a, 10);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0,p1|data:Selection;└─Selection|3323.33|cop[tikv]||le(test.r.a, 10);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p1,pm|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.r.a, 9);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:pm|data:Selection;└─Selection|3333.33|cop[tikv]||ge(test.r.a, 20);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||isnull(test.r.a);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p0,pm|data:Selection;└─Selection|20.00|cop[tikv]||in(test.r.a, 1, 25);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|19.99|root|partition:all|data:Selection;└─Selection|19.99|cop[tikv]||or(eq(test.r.a, 1), eq(test.r.b, 1));└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p0,p1|data:Selection;└─Selection|20.00|cop[tikv]||or(eq(test.r.a, 1), eq(test.r.a, 15));└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|8000.00|root|partition:all|data:Selection;└─Selection|8000.00|cop[tikv]||eq(plus(test.r.a, 1), 2);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.r.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|8000.00|root|partition:all|data:Selection;└─Selection|8000.00|cop[tikv]||eq(cast(test.r.a, decimal(10,0) BINARY), 1.5);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0|data:Selection;└─Selection|3323.33|cop[tikv]||lt(test.r.a, 10);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||nulleq(test.r.a, NULL);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|250.00|root|partition:p0,p1|data:Selection;└─Selection|250.00|cop[tikv]||ge(test.r.a, 5), le(test.r.a, 15);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0|data:Selection;└─Selection|3323.33|cop[tikv]||le(test.r.a, 5);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|6656.67|root|partition:all|data:Selection;└─Selection|6656.67|cop[tikv]||ne(test.r.a, 5);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableDual|0.00|root||rows:0
RS:TableReader|3333.33|root|partition:p1|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.r.a, 15);└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.l.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p1,pd|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.l.a, 2);└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||isnull(test.l.a);└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p0,pd|data:Selection;└─Selection|20.00|cop[tikv]||in(test.l.a, 1, 99);└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p0,p1|data:Selection;└─Selection|20.00|cop[tikv]||or(eq(test.l.a, 1), eq(test.l.a, 3));└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|3583.33|root|partition:p1,pd|data:Selection;└─Selection|3583.33|cop[tikv]||not(in(test.l.a, 1, 2));└─TableFullScan|10000.00|cop[tikv]|table:l|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.lc.a, "a");└─TableFullScan|10000.00|cop[tikv]|table:lc|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p1|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.lc.a, "b");└─TableFullScan|10000.00|cop[tikv]|table:lc|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:dual|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.lc.a, "A");└─TableFullScan|10000.00|cop[tikv]|table:lc|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p1|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.rc.a, 2020-01-01 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:rc|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0|data:Selection;└─Selection|3323.33|cop[tikv]||lt(test.rc.a, 2020-01-01 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:rc|keep order:false, stats:pseudo
RS:TableReader|250.00|root|partition:p1|data:Selection;└─Selection|250.00|cop[tikv]||gt(test.rc.a, 2020-06-01 00:00:00.000000), lt(test.rc.a, 2020-07-01 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:rc|keep order:false, stats:pseudo
RS:TableDual|0.00|root||rows:0
RS:TableReader|10.00|root|partition:p0,p1,p2|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.rcc.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:rcc|keep order:false, stats:pseudo
RS:TableReader|3.32|root|partition:p0|data:Selection;└─Selection|3.32|cop[tikv]||eq(test.rcc.a, 1), lt(test.rcc.b, 5);└─TableFullScan|10000.00|cop[tikv]|table:rcc|keep order:false, stats:pseudo
RS:TableReader|1.00|root|partition:p1|data:Selection;└─Selection|1.00|cop[tikv]||eq(test.rcc.a, 1), ge(test.rcc.b, 5), lt(test.rcc.b, 10);└─TableFullScan|10000.00|cop[tikv]|table:rcc|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p2,p3|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.rcc.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:rcc|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:all|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.rcc.b, 3);└─TableFullScan|10000.00|cop[tikv]|table:rcc|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p1|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.ry.a, 2020-05-05 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:ry|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p1,p2|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.ry.a, 2020-05-05 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:ry|keep order:false, stats:pseudo
RS:TableReader|250.00|root|partition:p1|data:Selection;└─Selection|250.00|cop[tikv]||ge(test.ry.a, 2020-01-01 00:00:00.000000), le(test.ry.a, 2020-12-31 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:ry|keep order:false, stats:pseudo
RS:TableReader|8000.00|root|partition:all|data:Selection;└─Selection|8000.00|cop[tikv]||eq(year(test.ry.a), 2020);└─TableFullScan|10000.00|cop[tikv]|table:ry|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p1|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.ru.a, 2020-05-05 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:ru|keep order:false, stats:pseudo
RS:TableReader|3323.33|root|partition:p0|data:Selection;└─Selection|3323.33|cop[tikv]||lt(test.ru.a, 2020-01-01 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:ru|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p2|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.hh.a, 1);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p2,p3|data:Selection;└─Selection|20.00|cop[tikv]||in(test.hh.a, 1, 2);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|250.00|root|partition:all|data:Selection;└─Selection|250.00|cop[tikv]||ge(test.hh.a, 1), le(test.hh.a, 2);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|250.00|root|partition:all|data:Selection;└─Selection|250.00|cop[tikv]||gt(test.hh.a, 1), lt(test.hh.a, 4);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||isnull(test.hh.a);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|8000.00|root|partition:all|data:Selection;└─Selection|8000.00|cop[tikv]||eq(plus(test.hh.a, 1), 2);└─TableFullScan|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.hy.a, 2020-01-01 00:00:00.000000);└─TableFullScan|10000.00|cop[tikv]|table:hy|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p0|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.k.a, "a");└─TableFullScan|10000.00|cop[tikv]|table:k|keep order:false, stats:pseudo
RS:TableReader|20.00|root|partition:p0,p2|data:Selection;└─Selection|20.00|cop[tikv]||in(test.k.a, "a", "b");└─TableFullScan|10000.00|cop[tikv]|table:k|keep order:false, stats:pseudo
RS:TableReader|10.00|root|partition:p1|data:Selection;└─Selection|10.00|cop[tikv]||isnull(test.k.a);└─TableFullScan|10000.00|cop[tikv]|table:k|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:p1|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.ru2.a, 5);└─TableFullScan|10000.00|cop[tikv]|table:ru2|keep order:false, stats:pseudo
RS:TableReader|1.00|root|partition:p0|data:Selection;└─Selection|1.00|cop[tikv]||eq(test.ru2.a, -1);└─TableFullScan|10000.00|cop[tikv]|table:ru2|keep order:false, stats:pseudo
RS:TableReader|3333.33|root|partition:all|data:Selection;└─Selection|3333.33|cop[tikv]||gt(test.ru2.a, -1);└─TableFullScan|10000.00|cop[tikv]|table:ru2|keep order:false, stats:pseudo
RS:10|6|f;1|1|a;9|5|e
RS:10|6|f;11|2|b;25|3|c;<nil>|4|d
RS:3|3;77|4
RS:1|1;77|4;<nil>|2
RS:c|2
RS:1|10|3;1|7|2
RS:<nil>|1|6
RS:1|10|3;4|99|4;5|5|5;9|9|7
RS:2019-05-05 00:00:00|1;2020-05-05 00:00:00|2
RS:-5|1;0|3;1|4
RS:-1|2;-5|1
RS:<nil>|6
RS:18446744073709551614;6
RS:1
RS:1;2;3;4
RS:4
RS:25|10|3
ERR: 1735 Unknown partition 'nosuch' in table 'r'
RS:1|1|a;9|5|e;<nil>|4|d
ERR: 1748 Found a row not matching the given partition set
OK
ERR: 1748 Found a row not matching the given partition set
OK
OK
RS:10|6|f;11|2|b;15|1|x;25|3|c
RS:11|2|b;15|1|x
RS:3;6
OK
RS:  └─Selection|3323.33|cop[tikv]||le(test.r.a, 10);PartitionUnion|6646.67|root||;│   └─TableFullScan|10000.00|cop[tikv]|table:r, partition:p0|keep order:false, stats:pseudo;│ └─Selection|3323.33|cop[tikv]||le(test.r.a, 10);└─TableFullScan|10000.00|cop[tikv]|table:r, partition:p1|keep order:false, stats:pseudo;└─TableReader|3323.33|root||data:Selection;├─TableReader|3323.33|root||data:Selection
RS:TableReader|10.00|root||data:Selection;└─Selection|10.00|cop[tikv]||eq(test.r.a, 11);└─TableFullScan|10000.00|cop[tikv]|table:r, partition:p1|keep order:false, stats:pseudo
RS:      └─HashAgg|1.00|cop[tikv]||funcs:count(1)->Column#21;    └─IndexReader|1.00|root||index:HashAgg;  │     └─IndexFullScan|10000.00|cop[tikv]|table:r, partition:p0, index:b(b)|keep order:false, stats:pseudo;  │     └─IndexFullScan|10000.00|cop[tikv]|table:r, partition:p1, index:b(b)|keep order:false, stats:pseudo;  │   └─HashAgg|1.00|cop[tikv]||funcs:count(1)->Column#15;  │   └─HashAgg|1.00|cop[tikv]||funcs:count(1)->Column#9;  │ └─IndexReader|1.00|root||index:HashAgg;  │ └─IndexReader|1.00|root||index:HashAgg;  └─HashAgg|1.00|root||funcs:count(Column#21)->Column#7;  ├─HashAgg|1.00|root||funcs:count(Column#15)->Column#7;  ├─HashAgg|1.00|root||funcs:count(Column#9)->Column#7;HashAgg|1.00|root||funcs:count(Column#7)->Column#6;└─IndexFullScan|10000.00|cop[tikv]|table:r, partition:pm, index:b(b)|keep order:false, stats:pseudo;└─PartitionUnion|3.00|root||
RS:        └─Selection(Probe)|1.00|cop[tikv]||gt(test.r.a, 5);        ├─IndexFullScan(Build)|102.97|cop[tikv]|table:r, partition:pm, index:b(b)|keep order:true, stats:pseudo;      └─IndexLookUp|1.00|root||;    └─Projection|1.00|root||test.r.a, test.r.b, test.r.c;  │       └─TableRowIDScan|102.97|cop[tikv]|table:r, partition:p0|keep order:false, stats:pseudo;  │       └─TableRowIDScan|102.97|cop[tikv]|table:r, partition:p1|keep order:false, stats:pseudo;  │     └─Selection(Probe)|1.00|cop[tikv]||gt(test.r.a, 5);  │     └─Selection(Probe)|1.00|cop[tikv]||gt(test.r.a, 5);  │     ├─IndexFullScan(Build)|102.97|cop[tikv]|table:r, partition:p0, index:b(b)|keep order:true, stats:pseudo;  │     ├─IndexFullScan(Build)|102.97|cop[tikv]|table:r, partition:p1, index:b(b)|keep order:true, stats:pseudo;  │   └─IndexLookUp|1.00|root||;  │   └─IndexLookUp|1.00|root||;  │ └─Projection|1.00|root||test.r.a, test.r.b, test.r.c;  │ └─Projection|1.00|root||test.r.a, test.r.b, test.r.c;  └─Limit|1.00|root||offset:0, count:1;  ├─Limit|1.00|root||offset:0, count:1;  ├─Limit|1.00|root||offset:0, count:1;TopN|1.00|root||test.r.b, offset:0, count:1;└─PartitionUnion|3.00|root||;└─TableRowIDScan|102.97|cop[tikv]|table:r, partition:pm|keep order:false, stats:pseudo
RS:10|6|f;11|2|b
RS:4|25
RS:10|6|f|10|6|f;11|2|b|11|2|b;15|1|x|15|1|x;25|3|c|25|3|c
RS:
OK
RS:    └─Selection|10.00|cop[tikv]||eq(test.r.a, 11);  └─TableReader|10.00|root|partition:p1|data:Selection;Projection|10.00|root||test.r.a, test.r.b, test.r.c;└─SelectLock|10.00|root||for update 0;└─TableFullScan|10000.00|cop[tikv]|table:r|keep order:false, stats:pseudo
ERR: 1105 Can't find column test.r._tidb_rowid in schema Column: [test.r.a,test.r.b,test.r.c] PKOrUK: [] NullableUK: []
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for update nowait 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for update 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:      └─Selection_30|9990.00|cop[tikv]||not(isnull(test.k.b));    │   └─TableFullScan_26|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;    │ └─Selection_27|9990.00|cop[tikv]||not(isnull(test.hh.b));    └─TableReader_31(Probe)|9990.00|root|partition:all|data:Selection_30;    ├─TableReader_28(Build)|9990.00|root|partition:all|data:Selection_27;  └─HashJoin_13|12487.50|root||inner join, equal:[eq(test.hh.b, test.k.b)];Projection_9|12487.50|root||test.hh.a, test.hh.b, test.k.a, test.k.b;└─SelectLock_11|12487.50|root||for update 0;└─TableFullScan_29|10000.00|cop[tikv]|table:y|keep order:false, stats:pseudo
RS:      └─Selection_30|9990.00|cop[tikv]||not(isnull(test.k.b));    │   └─TableFullScan_26|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo;    │ └─Selection_27|9990.00|cop[tikv]||not(isnull(test.hh.b));    └─TableReader_31(Probe)|9990.00|root|partition:all|data:Selection_30;    ├─TableReader_28(Build)|9990.00|root|partition:all|data:Selection_27;  └─HashJoin_13|12487.50|root||inner join, equal:[eq(test.hh.b, test.k.b)];Projection_9|12487.50|root||test.hh.a, test.hh.b, test.k.a, test.k.b;└─SelectLock_11|12487.50|root||for update 0;└─TableFullScan_29|10000.00|cop[tikv]|table:y|keep order:false, stats:pseudo
ERR: 1109 Unknown table 'zz' in locking clause
ERR: 1235 function LOCK IN SHARE MODE has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
OK
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for share 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
ERR: 1105 Can't find column test.hh._tidb_rowid in schema Column: [test.hh.a,test.hh.b] PKOrUK: [] NullableUK: []
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for share nowait 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for share 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:      └─Limit_14|1.00|cop[tikv]||offset:0, count:1;    └─TableReader_15|1.00|root|partition:all|data:Limit_14;  └─Limit_10|1.00|root||offset:0, count:1;Projection_7|1.00|root||test.hh.a, test.hh.b;└─SelectLock_9|1.00|root||for update 0;└─TableFullScan_13|1.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:  └─TableReader_13|10000.00|root|partition:all|data:TableFullScan_12;HashAgg_8|1.00|root||funcs:count(1)->Column#6;└─SelectLock_11|10000.00|root||for update 0;└─TableFullScan_12|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:  └─TableReader_9|10000.00|root|partition:all|data:TableFullScan_8;Projection_5|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_7|10000.00|root||for update 0;└─TableFullScan_8|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
RS:  └─TableReader_21|10000.00|root|partition:all|data:TableFullScan_20;HashJoin_11|8000.00|root||semi join, left side:Projection_19, equal:[eq(Column#10, Column#11)];│     └─TableFullScan_26|10000.00|cop[tikv]|table:k|keep order:false, stats:pseudo;│   └─TableReader_27|10000.00|root|partition:all|data:TableFullScan_26;│ └─SelectLock_25|10000.00|root||for update 0;└─Projection_19(Probe)|10000.00|root||test.hh.a, test.hh.b, cast(test.hh.a, double BINARY)->Column#10;└─TableFullScan_20|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo;├─Projection_24(Build)|10000.00|root||cast(test.k.a, double BINARY)->Column#11
RS:      └─TableReader_21|10000.00|root|partition:all|data:TableFullScan_20;    └─SelectLock_19|10000.00|root||for update 0;  │   └─TableFullScan_16|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo;  │ └─TableReader_17|10000.00|root|partition:all|data:TableFullScan_16;  └─Projection_18|10000.00|root||cast(test.ru2.a, decimal(20,0) BINARY)->Column#9;  ├─Projection_15|10000.00|root||cast(test.hh.a, decimal(20,0) BINARY)->Column#9;HashAgg_12|16000.00|root||group by:Column#9, funcs:firstrow(Column#9)->Column#9;└─TableFullScan_20|10000.00|cop[tikv]|table:ru2|keep order:false, stats:pseudo;└─Union_13|20000.00|root||
OK
ERR: 1105 Can't find column test.hh._tidb_rowid in schema Column: [test.hh.a,test.hh.b] PKOrUK: [] NullableUK: []
RS:    └─Selection_9|10.00|cop[tikv]||eq(test.hh.a, 1);  └─TableReader_10|10.00|root|partition:p2|data:Selection_9;Projection_5|10.00|root||test.hh.a, test.hh.b;└─SelectLock_7|10.00|root||for update wait 5;└─TableFullScan_8|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
OK
OK
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for update 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
OK
OK
RS:  └─TableReader_8|10000.00|root|partition:all|data:TableFullScan_7;Projection_4|10000.00|root||test.hh.a, test.hh.b;└─SelectLock_6|10000.00|root||for share 0;└─TableFullScan_7|10000.00|cop[tikv]|table:hh|keep order:false, stats:pseudo
