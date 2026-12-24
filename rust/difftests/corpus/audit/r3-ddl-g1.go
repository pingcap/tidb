-- gorun 2d5f0e4a879e
OK
OK
ERR: 1062 Duplicate entry '1' for key 'u4.PRIMARY'
RS:1|1
OK
RS:u6|CREATE TABLE `u6` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  UNIQUE KEY `uc` (`c`) /*T![global_index] GLOBAL */,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */ /*T![global_index] GLOBAL */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY HASH (`b`) PARTITIONS 2
OK
ERR: 1062 Duplicate entry '1' for key 'u6.PRIMARY'
ERR: 1062 Duplicate entry '1' for key 'u6.uc'
OK
RS:u7|CREATE TABLE `u7` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  UNIQUE KEY `uc` (`c`) /*T![global_index] GLOBAL */,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */ /*T![global_index] GLOBAL */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY HASH (`b`) PARTITIONS 2
OK
RS:u8|CREATE TABLE `u8` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */ /*T![global_index] GLOBAL */,\n  UNIQUE KEY `uc` (`c`) /*T![global_index] GLOBAL */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY HASH (`b`) PARTITIONS 2
OK
OK
OK
RS:u9|CREATE TABLE `u9` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`a`) /*T![clustered_index] NONCLUSTERED */ /*T![global_index] GLOBAL */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY HASH (`b`) PARTITIONS 2
ERR: 1062 Duplicate entry '1' for key 'u9.PRIMARY'
OK
OK
