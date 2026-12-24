-- gorun 2d5f0e4a879e
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
ERR: 1146 Table 'test.x1' doesn't exist
OK
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
OK
OK
OK
ERR: 1074 Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead
OK
OK
OK
ERR: 1074 Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead
OK
ERR: 1074 Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead
OK
ERR: 1074 Column length too big for column 'a' (max = 21845); use BLOB or TEXT instead
OK
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
OK
OK
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
ERR: 1074 Column length too big for column 'b' (max = 16383); use BLOB or TEXT instead
RS: use BLOB or TEXT instead;Error|1074|Column length too big for column 'b' (max = 16383)
RS:x1|CREATE TABLE `x1` (\n  `b` int DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
ERR: 1074 Column length too big for column 'a' (max = 255); use BLOB or TEXT instead
OK
OK
RS:Warning|1246|Converting column 'a' from VARCHAR to TEXT
RS:x3|CREATE TABLE `x3` (\n  `a` mediumtext DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:x4|CREATE TABLE `x4` (\n  `a` mediumblob DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:x1|CREATE TABLE `x1` (\n  `b` int DEFAULT NULL,\n  `c` mediumtext DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
ERR: 1074 Column length too big for column 'a' (max = 255); use BLOB or TEXT instead
