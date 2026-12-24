-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:id|int|YES||<nil>|;y|int|YES||<nil>|
RS:id|int|YES||<nil>|;y|int|YES|MUL|<nil>|
RS:fk2|CREATE TABLE `fk2` (\n  `id` int DEFAULT NULL,\n  `y` int DEFAULT NULL,\n  KEY `fkx` (`y`),\n  KEY `fky` (`id`),\n  CONSTRAINT `fkx` FOREIGN KEY (`y`) REFERENCES `fk1` (`x`) ON DELETE CASCADE ON UPDATE SET NULL,\n  CONSTRAINT `fky` FOREIGN KEY (`id`) REFERENCES `fk1` (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:fk1|PRIMARY|0|1|id|A|0|<nil>|<nil>||BTREE|||YES|<nil>;fk1|x|1|1|x|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>;fk2|fkx|1|1|y|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>;fk2|fky|1|1|id|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>;fk3|fkx|1|1|y|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>;ix2|a5|1|1|a|A|0|5|<nil>|YES|BTREE|||YES|<nil>;ix2|ab|1|1|a|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>;ix2|ab|1|2|b|A|0|3|<nil>|YES|BTREE|||YES|<nil>;ix2|mv|1|1|NULL|A|0|<nil>|<nil>|YES|BTREE|||YES|cast(`c` as signed array);ix2|uq|0|1|a|A|0|<nil>|<nil>|YES|BTREE|||YES|<nil>
RS:168h0m0s|0
