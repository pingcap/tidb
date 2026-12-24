-- gorun 2d5f0e4a879e
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 14 near "x"
RS:1
RS:2
RS:1|2
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 33 near "x"
ERR: 1146 Table 'test.v1p' doesn't exist
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 45 near "y, 00.50 as z, .5 as w, 1.e2 as q, 1e2 as r, 1.50e-3 as s, 0x0A as t, b'101' as u, 007 as v"
ERR: 1146 Table 'test.v1q' doesn't exist
ERR: 1146 Table 'test.v1q' doesn't exist
ERR: 1367 Illegal double '1e400' value found during parsing
ERR: 1146 Table 'test.v1r' doesn't exist
OK
RS:v1s|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `v1s` (`a`, `b`, `c`, `d`, `e`, `f`, `g`, `h`, `i`, `j`, `k`, `l`, `m`, `o`) AS SELECT _UTF8MB4'ab' AS `a`,_UTF8'x' AS `b`,_LATIN1'x' AS `c`,_BINARY'x' AS `d`,x'' AS `e`,NULL AS `f`,TRUE AS `g`,DATE '2020-01-01' AS `h`,TIME '10:00:00' AS `i`,TIMESTAMP '2020-01-01 00:00:00' AS `j`,_UTF8MB4'q''q' AS `k`,_UTF8MB4'd"d' AS `l`,_UTF8MB4'n\nn' AS `m`,_UTF8MB4'\\\\' AS `o`|utf8mb4|utf8mb4_bin
OK
OK
RS:r1|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r1` (`c1`, `c2`, `c3`, `c4`, `c5`, `c6`, `c7`, `c8`, `c9`, `c10`, `c11`, `c12`, `c13`, `c14`, `c15`, `c16`, `c17`, `c18`, `c19`, `c20`, `c21`, `c22`, `c23`, `c24`, `c25`, `c26`) AS SELECT `a` BETWEEN 1 AND 2 AS `c1`,`a` NOT IN (1,2) AS `c2`,NOT `a` AS `c3`,!`a` AS `c4`,~`a` AS `c5`,-`a` AS `c6`,-(-`a`) AS `c7`,`a` IS NOT NULL AS `c8`,`a` IS TRUE AS `c9`,`a` IS NOT FALSE AS `c10`,`a` IS NULL AS `c11`,`b` LIKE _UTF8MB4'a%' ESCAPE '!' AS `c12`,`b` NOT LIKE _UTF8MB4'x' AS `c13`,`b` REGEXP _UTF8MB4'x' AS `c14`,`b` REGEXP _UTF8MB4'x' AS `c15`,`b` NOT REGEXP _UTF8MB4'x' AS `c16`,`a` DIV 2 AS `c17`,`a`%2 AS `c18`,`a`%2 AS `c19`,`a` XOR 1 AS `c20`,`a`<=>1 AS `c21`,`a`!=1 AS `c22`,`a`!=1 AS `c23`,`a`<<1>>2 AS `c24`,(`a`+1)*2 AS `c25`,`a`|1&2^3 AS `c26` FROM `test`.`t`|utf8mb4|utf8mb4_bin
OK
RS:r2|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r2` (`c1`, `c2`, `c3`, `c4`, `c5`, `c6`, `c7`, `c8`, `c9`, `c10`, `c11`, `c12`, `c13`, `c14`, `c15`, `c16`, `c17`, `c18`, `c19`) AS SELECT CASE `a` WHEN 1 THEN _UTF8MB4'x' ELSE _UTF8MB4'y' END AS `c1`,CASE WHEN `a` THEN 1 END AS `c2`,CAST(`a` AS CHAR(5) CHARSET UTF8) AS `c3`,CAST(`a` AS BINARY) AS `c4`,CAST(`b` AS BINARY(3)) AS `c5`,CAST(`a` AS UNSIGNED) AS `c6`,CAST(`a` AS DECIMAL(10, 2)) AS `c7`,CAST(`a` AS DATETIME(3)) AS `c8`,CAST(`j` AS JSON) AS `c9`,CAST(`a` AS DOUBLE) AS `c10`,CAST(`a` AS FLOAT) AS `c11`,CAST(`a` AS YEAR) AS `c12`,CONVERT(`b`, CHAR(3)) AS `c13`,CONVERT(`b` USING 'latin1') AS `c14`,BINARY `b` AS `c15`,`b` COLLATE utf8mb4_bin AS `c16`,CAST(`a` AS DOUBLE) AS `c17`,CAST(`a` AS TIME(2)) AS `c18`,CAST(`a` AS DATE) AS `c19` FROM `test`.`t`|utf8mb4|utf8mb4_bin
OK
RS:r3|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r3` (`c1`, `c2`, `c3`, `c4`, `c5`, `c6`, `c7`, `c8`, `c9`, `c10`, `c11`, `c12`, `c13`, `c14`, `c15`, `c16`, `c17`, `c18`, `c19`, `c20`) AS SELECT TRIM(`b`) AS `c1`,TRIM(_UTF8MB4'x' FROM `b`) AS `c2`,TRIM(LEADING _UTF8MB4' ' FROM `b`) AS `c3`,TRIM(TRAILING _UTF8MB4'x' FROM `b`) AS `c4`,SUBSTRING(`b`, 2, 3) AS `c5`,SUBSTR(`b`, 2) AS `c6`,POSITION(_UTF8MB4'a' IN `b`) AS `c7`,EXTRACT(YEAR_MONTH FROM `d`) AS `c8`,DATE_ADD(`d`, INTERVAL 1 DAY) AS `c9`,DATE_ADD(`d`, INTERVAL _UTF8MB4'1:1' MINUTE_SECOND) AS `c10`,DATE_SUB(`d`, INTERVAL 1 YEAR) AS `c11`,DATE_ADD(`d`, INTERVAL 1 DAY) AS `c12`,SUBDATE(`d`, INTERVAL 3 DAY) AS `c13`,ADDDATE(`d`, INTERVAL 3 HOUR) AS `c14`,TIMESTAMPADD(WEEK, 1, `d`) AS `c15`,TIMESTAMPDIFF(MONTH, `d`, `d`) AS `c16`,GET_FORMAT(DATE, _UTF8MB4'usa') AS `c17`,CHAR_FUNC(65, 66, 'utf8') AS `c18`,WEIGHT_STRING(`b` AS CHAR(3)) AS `c19`,GROUP_CONCAT(DISTINCT `b` ORDER BY `a` DESC,`b` SEPARATOR '|') AS `c20` FROM `test`.`t` GROUP BY `b`,`d`,`j`|utf8mb4|utf8mb4_bin
OK
RS:r4|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r4` (`c1`, `c2`, `c3`, `c4`, `c5`, `c6`, `c7`, `c8`, `c9`, `c10`, `c11`, `c12`) AS SELECT COUNT(1) AS `c1`,COUNT(DISTINCT `a`, `b`) AS `c2`,SUM(`a`) AS `c3`,JSON_ARRAYAGG(`a`) AS `c4`,JSON_OBJECTAGG(`b`, `a`) AS `c5`,BIT_AND(`a`) AS `c6`,STDDEV_POP(`a`) AS `c7`,STDDEV_POP(`a`) AS `c8`,VAR_POP(`a`) AS `c9`,APPROX_PERCENTILE(`a`, 50) AS `c10`,MAX(DISTINCT `a`) AS `c11`,ANY_VALUE(`a`) AS `c12` FROM `test`.`t`|utf8mb4|utf8mb4_bin
ERR: 1235 This version of TiDB doesn't yet support 'IGNORE NULLS'
ERR: 3587 Window '<unnamed window>' with RANGE N PRECEDING/FOLLOWING frame requires exactly one ORDER BY expression, of numeric or temporal type
ERR: 1146 Table 'test.r5' doesn't exist
ERR: 1351 View's SELECT contains a variable or parameter
ERR: 1146 Table 'test.r6' doesn't exist
OK
RS:r7|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r7` (`a`) AS SELECT `x`.`a` AS `a` FROM (SELECT 1 AS `a` UNION SELECT 2 AS `2` UNION ALL (SELECT 3 AS `3` ORDER BY 1 LIMIT 1) EXCEPT SELECT 4 AS `4` INTERSECT SELECT 5 AS `5` ORDER BY `a` DESC LIMIT 2,5) AS `x`|utf8mb4|utf8mb4_bin
OK
RS:r8|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r8` (`n`, `z`) AS WITH RECURSIVE `c` (`n`) AS (SELECT 1 AS `1` UNION ALL SELECT `n`+1 AS `n+1` FROM `c` WHERE `n`<3), `d` AS (SELECT 2 AS `z`) SELECT `c`.`n` AS `n`,`d`.`z` AS `z` FROM (`c`) JOIN `d`|utf8mb4|utf8mb4_bin
ERR: 1052 Column 'a' in from clause is ambiguous
OK
RS:r9|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r9` (`a`) AS SELECT `t1`.`a` AS `a` FROM ((((`test`.`t` AS `t1` LEFT JOIN ((`test`.`t` AS `t2`) JOIN `test`.`t` AS `t8`) ON `t1`.`a`=`t2`.`a`) RIGHT JOIN `test`.`t` AS `t3` ON `t3`.`a`=`t1`.`a`) JOIN `test`.`t` AS `t5`) JOIN `test`.`t` AS `t6`) STRAIGHT_JOIN `test`.`t` AS `t7` ON `t6`.`a`=`t7`.`a` WHERE EXISTS (SELECT 1 AS `1`) AND `t1`.`a` IN (SELECT `a` AS `a` FROM `test`.`t`) AND `t1`.`a`>ANY (SELECT 1 AS `1`) AND `t1`.`a`=ALL (SELECT 1 AS `1`) AND ROW(`t1`.`a`,1)=(SELECT 1 AS `1`,2 AS `2`) AND NOT EXISTS (SELECT 3 AS `3`)|utf8mb4|utf8mb4_bin
OK
ERR: 1235 This version of TiDB doesn't yet support 'SQL_CALC_FOUND_ROWS outside a top-level SELECT'
OK
RS:r11|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r11` (`a`) AS SELECT `a` AS `a` FROM `test`.`t` GROUP BY `a` WITH ROLLUP HAVING GROUPING(`a`)=1 ORDER BY `a` DESC,1 LIMIT 1,3|utf8mb4|utf8mb4_bin
ERR: 8128 Invalid TABLESAMPLE: Only supports REGIONS sampling method
OK
ERR: 1146 Table 'test.t' doesn't exist
ERR: 1146 Table 'test.t' doesn't exist
OK
RS:r13|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r13` (`a`, `b`, `j`, `d`) AS TABLE `test`.`t`|utf8mb4|utf8mb4_bin
ERR: 1051 Unknown table ''
OK
RS:r15|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r15` (`x`, `y`, `z`, `w`, `v`) AS SELECT (SELECT `a` AS `a` FROM `test`.`t` LIMIT 1) AS `x`,((1)) AS `y`,(SELECT 1 AS `1`)+1 AS `z`,ROW(1,2)=ROW(1,2) AS `w`,ROW(1,2) IN (ROW(1,2),ROW(3,4)) AS `v`|utf8mb4|utf8mb4_bin
OK
RS:r16|CREATE ALGORITHM=UNDEFINED DEFINER=``@`` SQL SECURITY DEFINER VIEW `r16` (`a``b`) AS SELECT `a``b` AS `a``b` FROM (SELECT 1 AS `a``b`) AS `x`|utf8mb4|utf8mb4_bin
OK
RS:r17|CREATE ALGORITHM=MERGE DEFINER=`u`@`h` SQL SECURITY INVOKER VIEW `r17` (`x`, `y`) AS SELECT `a` AS `a`,`b` AS `b` FROM `test`.`t`|utf8mb4|utf8mb4_bin
OK
RS:r18|CREATE ALGORITHM=TEMPTABLE DEFINER=``@`` SQL SECURITY DEFINER VIEW `r18` (`a`) AS SELECT `a` AS `a` FROM `test`.`t`|utf8mb4|utf8mb4_bin
