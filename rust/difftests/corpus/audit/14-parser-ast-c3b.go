-- gorun 2d5f0e4a879e
OK
RS:中文|E4B8ADE69687|utf8|6
RS:中文
OK
OK
RS:中|E4B8AD
RS:中;文字
RS:表|CREATE TABLE `表` (\n  `列` varchar(20) DEFAULT '默认' COMMENT '注释'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
ERR: 1115 Unsupported character introducer: 'gbk'
OK
RS:e1|CREATE TABLE `e1` (\n  `a` enum('中','国') DEFAULT NULL,\n  `b` set('中','国') DEFAULT NULL,\n  `c` varchar(5) CHARACTER SET gbk COLLATE gbk_chinese_ci DEFAULT '中'\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
OK
RS:1|3|B9FA
OK
RS:v中|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v中` (`x`, `列`) AS SELECT _UTF8'中' AS `x`,`列` AS `列` FROM `test`.`表` WHERE `列` IN (_UTF8'文字')|utf8|utf8_bin
RS:中|文字
RS:誠\|E8AAA0|許'x
RS:列|注释
RS:中中
RS:中
ERR: 1054 Unknown column '中' in 'field list'
ERR: 1146 Table 'test.中' doesn't exist
RS:1
OK
RS:pt|CREATE TABLE `pt` (\n  `a` varchar(9) CHARACTER SET gbk COLLATE gbk_chinese_ci DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\nPARTITION BY LIST COLUMNS(`a`)\n(PARTITION `p0` VALUES IN ('中'),\n PARTITION `p1` VALUES IN ('国'))
RS:[]|e1c71d1661ae46e09b7aaec1c390957f0d6260410df4e4bc71b9c8d681021471
OK
RS:中|E4B8AD
OK
RS:中|E4B8AD|utf8
RS:�|EFBFBD
RS:��
RS:EFBFBD20
RS:�
ERR: 1366 Incorrect string value '\xEF\xBF\xBD' for column 'c'
ERR: 1054 Unknown column '�' in 'field list'
RS:�'
RS:EFBFBDEFBFBDEFBFBD|F09F9880|EFBFBDEFBFBD
RS:1
RS:1
RS:EFBFBD|EFBFBD
