-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1;2|2
RS:1|1;2|2;3|3
RS:1|1;2|2
RS:1|1;2|2;3|3
RS:1|1;1|1
RS:1|1;1|1;2|2;2|2;3|3
RS:1;2
RS:4
RS:1|1;2|2
RS:1;2
RS:1|1;2|2
RS:1|1;2|2;3|3
ERR: 1051 Unknown table ''
OK
RS:4
OK
RS:4
RS:1|1;2|2
RS:t1;t2
RS:a|int|NO|PRI|<nil>|;b|int|YES||<nil>|
RS:t1|0|PRIMARY|1|a|A|0|<nil>|<nil>||BTREE|||YES|<nil>|YES|NO
RS:utf8mb4_0900_ai_ci|utf8mb4|255||Yes|0|NO PAD;utf8mb4_0900_bin|utf8mb4|309||Yes|1|NO PAD
RS:
RS:
RS:t1|CREATE TABLE `t1` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:InnoDB|DEFAULT|Supports transactions, row-level locking, and foreign keys|YES|YES|YES
RS:ascii|US ASCII|ascii_bin|1;binary|binary|binary|1
RS:  └─Limit|2.00|cop[tikv]||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─TableFullScan|2.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─TableReader|2.00|root||data:Limit
RS:Insert|N/A|root||N/A;└─TableFullScan|10000.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
RS:      └─Limit|2.00|cop[tikv]||offset:0, count:2;    └─TableReader|2.00|root||data:Limit;  │     └─TableFullScan|2.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;  │   └─Limit|2.00|cop[tikv]||offset:0, count:2;  │ └─TableReader|2.00|root||data:Limit;  └─Limit|2.00|root||offset:0, count:2;  ├─Limit|2.00|root||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─TableFullScan|2.00|cop[tikv]|table:t1|keep order:false, stats:pseudo;└─Union|2.00|root||
OK
RS:1|1;2|2
OK
RS:1|1;2|2;3|3
OK
RS:1|1;2|2;3|3;4|4
OK
RS:
RS:
RS:
RS:
RS:
OK
RS:1
RS:
OK
RS:
RS:1|1
OK
RS:0
