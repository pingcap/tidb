-- gorun 2d5f0e4a879e
OK
OK
OK
RS:2
RS:3
RS:1;3
RS:2
OK
RS:w1|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `w1` (`a`) AS (SELECT `a` AS `a` FROM `test`.`t` ORDER BY `a` DESC LIMIT 2) ORDER BY `a` LIMIT 1|utf8mb4|utf8mb4_bin
RS:2
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 21 near "for update"
RS:2
RS:1
OK
RS:1
RS:1
OK
RS:v27|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v27` (`a`) AS SELECT `a` AS `a` FROM `test`.`t`|utf8mb4|utf8mb4_bin
RS:1;2;3
ERR: 1105 'CREATE TABLE ... SELECT' is not implemented yet
RS:1;2;3
RS:1;2;3
RS:INFORMATION_SCHEMA
RS:
RS:
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 17 near "schemas"
