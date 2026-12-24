-- gorun 2d5f0e4a879e
OK
ERR: 1105 pd http client unavailable
OK
ERR: 1105 pd http client unavailable
OK
ERR: 1105 pd http client unavailable
OK
RS:s2|CREATE TABLE `s2` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] CLUSTERED */,\n  KEY `ib` (`b`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY HASH (`a`) PARTITIONS 2\n/*T![region_split] SPLIT BETWEEN (0) AND (10000) REGIONS 4 */\n/*T![region_split] SPLIT INDEX `ib` BETWEEN (0) AND (10000) REGIONS 3 */
OK
OK
