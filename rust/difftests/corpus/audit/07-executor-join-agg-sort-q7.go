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
RS:10|[a]|<nil>;11|[b ]|[b];12|[b ]|[b];13|[a]|[a];14|[2]|[b ];15|[1]|[A];16|[b ]|[1];17|<nil>|[A];18|[a]|[A];19|[2]|[];1|<nil>|[a];20|[a]|[A];2|[a]|[b];3|[2]|<nil>;4|[2]|[];5|[b]|[1];6|[a]|<nil>;7|[A]|[b];8|[a]|[];9|[2]|[b ]
RS:10;11;12;13;15;16;18;2;20;5;6;7;8
RS:10;11;12;13;15;16;18;2;20;5;6;7;8
RS:      └─Selection_25|17.00|cop[tikv]||not(isnull(test.t2.c));    │ └─IndexFullScan_19|1.00|cop[tikv]|table:x, index:ks(s)|keep order:false;    └─IndexReader_26(Probe)|17.00|root||index:Selection_25;    ├─IndexReader_20(Build)|1.00|root||index:IndexFullScan_19;  └─HashJoin_34|5.00|root||inner join, equal:[eq(test.t2.s, test.t2.c)];StreamAgg_16|1.00|root||group by:test.t2.id, funcs:firstrow(test.t2.id)->test.t2.id;└─IndexFullScan_24|20.00|cop[tikv]|table:y, index:kbc(b, c)|keep order:false;└─Sort_38|5.00|root||test.t2.id
RS:10;11;12;13;15;16;18;2;20;5;6;7;8
RS:10;11;12;13;15;16;18;2;20;5;6;7;8
RS:10;11;12;13;15;16;18;2;20;5;6;7;8
RS:10;12;13;17;18;2;20;22;23;24;4;5;6;7;8
RS:      └─Selection_41|21.00|cop[tikv]||not(isnull(test.t1.c));    │ └─IndexFullScan_32|1.00|cop[tikv]|table:x, index:ks(s)|keep order:false, stats:partial[ks:allEvicted];    └─IndexReader_42(Probe)|21.00|root||index:Selection_41;    ├─IndexReader_33(Build)|1.00|root||index:IndexFullScan_32;  └─HashJoin_51|6.25|root||inner join, equal:[eq(test.t1.s, test.t1.c)];StreamAgg_16|1.00|root||group by:test.t1.id, funcs:firstrow(test.t1.id)->test.t1.id;└─IndexFullScan_40|25.00|cop[tikv]|table:y, index:kbc(b, c)|keep order:false, stats:partial[ks:allEvicted];└─Sort_70|6.25|root||test.t1.id
