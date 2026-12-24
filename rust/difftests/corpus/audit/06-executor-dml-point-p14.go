-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:
RS:Warning|1292|Truncated incorrect DOUBLE value: 'abc';Warning|1292|Truncated incorrect DOUBLE value: 'abc'
OK
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
OK
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
OK
RS:1
RS:Warning|1105|skip prepared plan-cache: '1x' may be converted to INT;Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
OK
OK
RS:1;2
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '2y';Warning|1292|Truncated incorrect DOUBLE value: '2y'
OK
RS:
RS:Warning|1105|skip prepared plan-cache: get a TableDual plan;Warning|1292|Incorrect time value: '1x';Warning|1292|Incorrect time value: '1x';Warning|1292|Incorrect time value: '1x';Warning|1292|Incorrect time value: '1x';Warning|1292|Incorrect time value: '1x'
OK
RS:
RS:Warning|1105|Incorrect datetime value: '2020-01-01x';Warning|1105|Incorrect datetime value: '2020-01-01x';Warning|1105|Incorrect datetime value: '2020-01-01x'
OK
RS:
RS:Warning|1105|Incorrect datetime value: '2020-01-01x';Warning|1105|Incorrect datetime value: '2020-01-01x';Warning|1105|Incorrect datetime value: '2020-01-01x'
OK
OK
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
RS:Error|1292|Truncated incorrect DOUBLE value: '1x';Warning|1105|skip prepared plan-cache: '1x' may be converted to INT
OK
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
OK
RS:3
RS:Warning|1105|skip prepared plan-cache: '1x' may be converted to INT;Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
OK
OK
RS:
RS:
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
RS:
RS:Warning|1292|Truncated incorrect DOUBLE value: 'abc';Warning|1292|Truncated incorrect DOUBLE value: 'abc'
RS:1;2
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '2y';Warning|1292|Truncated incorrect DOUBLE value: '2y'
RS:1
RS:Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x';Warning|1292|Truncated incorrect DOUBLE value: '1x'
RS:
RS:Warning|1292|Incorrect time value: '1x'
ERR: 1292 Truncated incorrect DOUBLE value: '1x'
RS:Error|1292|Truncated incorrect DOUBLE value: '1x'
ERR: 1149 syntax error, unexpected '?'
OK
OK
ERR: 1366 Incorrect int value: '7x' for column 'id' at row 1
OK
OK
RS:
RS:1|1|1|a|2020-01-01 00:00:00|x;2|2|<nil>|b|<nil>|y;3|<nil>|3|c|2021-01-01 00:00:00|x;7|<nil>|9|<nil>|<nil>|<nil>
OK
OK
OK
RS:Warning|1366|Incorrect int value: '8x' for column 'id' at row 1;Warning|1366|Incorrect int value: 'z' for column 'a' at row 1
OK
RS:Warning|1062|Duplicate entry '8' for key 't.PRIMARY';Warning|1366|Incorrect int value: '8x' for column 'id' at row 1;Warning|1366|Incorrect int value: 'z' for column 'a' at row 1
