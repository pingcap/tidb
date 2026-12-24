-- gorun 2d5f0e4a879e
RS:ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
RS: use BLOB or TEXT instead;Error|1074|Column length too big for column 'a' (max = 16383)
ERR: 1146 Table 'test.y104' doesn't exist
ERR: 1074 Column length too big for column 'a' (max = 16383); use BLOB or TEXT instead
ERR: 1074 Column length too big for column 'a' (max = 65535); use BLOB or TEXT instead
OK
RS:z60|CREATE TABLE `z60` (\n  `b` int DEFAULT NULL,\n  `a` int GENERATED ALWAYS AS (`b`) VIRTUAL COMMENT 'x'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:z61|CREATE TABLE `z61` (\n  `b` int DEFAULT NULL,\n  `a` int GENERATED ALWAYS AS (1) VIRTUAL COMMENT 'x'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:z62|CREATE TABLE `z62` (\n  `b` int DEFAULT NULL,\n  `a` int GENERATED ALWAYS AS (`b`) VIRTUAL COMMENT 'x'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:z63|CREATE TABLE `z63` (\n  `b` int DEFAULT NULL,\n  `a` int GENERATED ALWAYS AS (`b`) VIRTUAL COMMENT 'x',\n  `c` varchar(5) GENERATED ALWAYS AS (concat(`b`, _utf8mb4'a')) VIRTUAL COMMENT 'x'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
