-- gorun 2d5f0e4a879e
OK
OK
ERR: 1364 Field 'a' doesn't have a default value
OK
ERR: 1364 Field 'a' doesn't have a default value
OK
OK
ERR: 1364 Field 'a' doesn't have a default value
ERR: 1364 Field 'a' doesn't have a default value
ERR: 1364 Field 'a' doesn't have a default value
RS:a|1|1;b|2|2
RS:a3|CREATE TABLE `a3` (\n  `a` varchar(6) NOT NULL,\n  `b` int NOT NULL,\n  `c` int DEFAULT NULL,\n  PRIMARY KEY (`a`,`b`) /*T![clustered_index] CLUSTERED */,\n  UNIQUE KEY `c` (`c`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:a|<nil>|NO;b|<nil>|NO;c|<nil>|YES
OK
OK
ERR: 1364 Field 'a' doesn't have a default value
OK
ERR: 1364 Field 'a' doesn't have a default value
ERR: 1364 Field 'a' doesn't have a default value
ERR: 1054 Unknown column 'nosuch' in 'field list'
