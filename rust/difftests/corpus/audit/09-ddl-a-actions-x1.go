-- gorun 2d5f0e4a879e
OK
RS:t85|CREATE TABLE `t85` (\n  `a` varchar(10) GENERATED ALWAYS AS (concat(`b`, _utf8mb4'x')) VIRTUAL NOT NULL COMMENT 'c',\n  `b` varchar(5) DEFAULT NULL COMMENT 'bb'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:a|varchar(10)|utf8mb4_bin|NO||<nil>|VIRTUAL GENERATED|select,insert,update,references|c;b|varchar(5)|utf8mb4_bin|YES||<nil>||select,insert,update,references|bb
RS:a|c;b|bb
OK
RS:t86|CREATE TABLE `t86` (\n  `a` varchar(10) GENERATED ALWAYS AS (concat(`b`, _utf8mb4'x')) VIRTUAL COMMENT 'c',\n  `b` varchar(5) DEFAULT NULL COMMENT 'bb'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:t87|CREATE TABLE `t87` (\n  `a` varchar(10) GENERATED ALWAYS AS (concat(`b`, _utf8mb4'x')) STORED COMMENT 'c',\n  `b` varchar(5) DEFAULT NULL COMMENT 'bb'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:t88|CREATE TABLE `t88` (\n  `a` varchar(10) GENERATED ALWAYS AS (concat(`b`, _utf8mb4'x')) STORED NOT NULL COMMENT 'c',\n  `b` varchar(5) DEFAULT NULL COMMENT 'bb',\n  `c` int NOT NULL COMMENT 'cc',\n  `d` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT 'dd',\n  `e` int NOT NULL AUTO_INCREMENT COMMENT 'ee',\n  `f` bigint DEFAULT NULL COMMENT 'ff',\n  PRIMARY KEY (`e`) /*T![clustered_index] CLUSTERED */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
ERR: 1105 expression should not be an empty string
ERR: 1105 Table partition metadata not correct, neither partition expression or list of partition columns
OK
RS:u3|CREATE TABLE `u3` (\n  `a` int NOT NULL,\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `a` (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY KEY () PARTITIONS 3
ERR: 1146 Table 'test.u1' doesn't exist
ERR: 1146 Table 'test.u1' doesn't exist
