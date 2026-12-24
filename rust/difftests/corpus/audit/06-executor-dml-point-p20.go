-- gorun 2d5f0e4a879e
OK
OK
OK
RS:
OK
RS:Warning|1365|Division by 0
RS:2|<nil>
OK
RS:Warning|1365|Division by 0
RS:t
RS:
RS:Warning|1365|Division by 0
RS:2
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x'
RS:1
RS:1
RS:<nil>
RS:1|0
ERR: 1146 Table 'test.nosuch' doesn't exist
RS:1|1
RS:Update_3|N/A|root||N/A;└─TableFullScan_5|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader_6|10000.00|root||data:TableFullScan_5
RS:
RS:  └─Selection_7|8000.00|cop[tikv]||eq(cast(test.t.b, double BINARY), plus(cast("1x", double BINARY), 0));Update_4|N/A|root||N/A;└─TableFullScan_6|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader_8|8000.00|root||data:Selection_7
RS:
RS:    └─Selection|8000.00|cop[tikv]||eq(cast(test.t.a, double BINARY), cast("1x", double BINARY));  └─Projection|8000.00|cop[tikv]||test.t._tidb_rowid;Delete|N/A|root||N/A;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader|8000.00|root||data:Projection
RS:
RS:
OK
RS:3
RS:-1
OK
RS:0
OK
RS:0
RS:t
RS:0
OK
OK
RS:0
OK
RS:Projection_3|1.00|root||1->Column#1;└─TableDual_4|1.00|root||rows:1
RS:-1
OK
OK
RS:0
OK
RS:2|2x|2.50
RS:4
RS:1
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
RS:
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
RS:t|CREATE TABLE `t` (\n  `a` int DEFAULT NULL,\n  `b` varchar(10) DEFAULT NULL,\n  `c` decimal(5,2) unsigned DEFAULT NULL\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
RS:TableReader_5|10000.00|root||data:TableFullScan_4;└─TableFullScan_4|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
RS:t
RS:1
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
OK
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
OK
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 30 near "analyze select 1"
RS:4
RS:2|2x|2.50;2|2x|2.50;3|3|3.00;3|3|3.00
OK
RS:4
RS:3|3|3.00;3|3|3.00;9|2x|2.50;9|2x|2.50
RS:1
ERR: 1265 Incorrect value: '1x' for column '_tidb_rowid'
RS:Error|1265|Incorrect value: '1x' for column '_tidb_rowid'
ERR: 1265 Incorrect value: '10x' for column '_tidb_rowid'
RS:-2.00;-2.00;-2.50;-2.50
RS:0;0;0;0
ERR: 1067 Invalid default value for 'a'
ERR: 1067 Invalid default value for 'a'
ERR: 1067 Invalid default value for 'a'
OK
ERR: 1067 Invalid default value for 'a'
RS:Error|1067|Invalid default value for 'a'
OK
RS:
OK
RS:Warning|1264|Out of range value for column 'c' at row 1;Warning|1366|Incorrect int value: '1x' for column 'a' at row 1;Warning|1406|Data too long for column 'b' at row 1
OK
RS:Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)'
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
OK
ERR: 1365 Division by 0
ERR: 1365 Division by 0
RS:Error|1365|Division by 0
OK
RS:Warning|1365|Division by 0;Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)';Warning|1690|DECIMAL value is out of range in '(5, 2)'
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
