-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:1|1|1;1|1|2;2|2|2
ERR: 1062 Duplicate entry '1-1' for key 't.ua'
RS:1|1|1;1|1|2;2|2|2
RS:t|CREATE TABLE `t` (\n  `id` int DEFAULT NULL,\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `ua` (`id`,`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY RANGE (`id`)\n(PARTITION `p0` VALUES LESS THAN (100),\n PARTITION `p1` VALUES LESS THAN (200))
ERR: 1062 Duplicate entry '1-1' for key 't.ua'
RS:1|1|1;1|1|2;2|2|2
RS:t|CREATE TABLE `t` (\n  `id` int DEFAULT NULL,\n  `a` int DEFAULT NULL,\n  `b` int DEFAULT NULL,\n  UNIQUE KEY `ua` (`id`,`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY RANGE (`id`)\n(PARTITION `p0` VALUES LESS THAN (100),\n PARTITION `p1` VALUES LESS THAN (200))
ERR: 1062 Duplicate entry '1-1' for key 't.ua'
RS:1|1|1;1|1|2;2|2|2
ERR: 1062 Duplicate entry '1-1' for key 't.ua'
RS:1|1|1;1|1|2;2|2|2
OK
