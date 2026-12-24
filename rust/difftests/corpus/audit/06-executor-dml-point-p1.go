-- gorun 2d5f0e4a879e
OK
OK
OK
ERR: 1292 Truncated incorrect DOUBLE value: 'abc'
ERR: 1292 Truncated incorrect DOUBLE value: 'abc'
ERR: 1406 Data Too Long, field len 3, data len 6
ERR: 1292 Incorrect date value: '2020-13-01'
ERR: 1690 DECIMAL value is out of range in '(4, 1)'
ERR: 1690 constant 1000 overflows tinyint
ERR: 1292 Truncated incorrect DOUBLE value: 'zz'
ERR: 1265 Data truncated for column '%s' at row %d
ERR: 1292 Incorrect timestamp value: '2020-02-30'
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 1406 Data Too Long, field len 3
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: 'abc'
OK
RS:Warning|1406|Data Too Long, field len 3, data len 6
OK
RS:Warning|1292|Incorrect date value: '2020-13-01'
OK
RS:Warning|1690|DECIMAL value is out of range in '(4, 1)'
OK
RS:Warning|1690|constant 1000 overflows tinyint;Warning|1690|constant 2000 overflows tinyint
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: 'zz'
OK
RS:Warning|1265|Data truncated for column '%s' at row %d
OK
RS:Warning|1292|Incorrect timestamp value: '2020-02-30'
OK
RS:Warning|3140|Invalid JSON text: The document root must not be followed by other values.
OK
RS:Warning|1406|Data Too Long, field len 3
ERR: 1366 Incorrect int value: 'abc' for column 'a' at row 1
ERR: 1406 Data too long for column 'b' at row 1
ERR: 1292 Incorrect date value: '2020-13-01' for column 'c' at row 1
ERR: 1264 Out of range value for column 'd' at row 1
ERR: 1264 Out of range value for column 'e' at row 1
ERR: 1366 Incorrect year value: 'zz' for column 'y' at row 1
ERR: 1265 Data truncated for column 'f' at row 1
ERR: 1292 Incorrect timestamp value: '2020-02-30' for column 'g' at row 1
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 1406 Data too long for column 'bi' at row 1
OK
RS:Warning|1264|Out of range value for column 'd' at row 1;Warning|1264|Out of range value for column 'e' at row 1;Warning|1265|Data truncated for column 'f' at row 1;Warning|1292|Incorrect date value: '2020-13-01' for column 'c' at row 1;Warning|1292|Incorrect timestamp value: '2020-02-30' for column 'g' at row 1;Warning|1366|Incorrect int value: 'abc' for column 'a' at row 1;Warning|1366|Incorrect year value: 'zz' for column 'y' at row 1;Warning|1406|Data too long for column 'b' at row 1;Warning|1406|Data too long for column 'bi' at row 1
OK
RS:Warning|3140|Invalid JSON text: The document root must not be followed by other values.
RS:0|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;0|abc|0000-00-00|999.9|127|0||0000-00-00 00:00:00|<nil>|;<nil>|<nil>|0000-00-00|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|999.9|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|127|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|127|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>|0|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|0000-00-00 00:00:00|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;<nil>|<nil>|<nil>|<nil>|<nil>|<nil>||<nil>|<nil>|<nil>;<nil>|abc|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>
OK
OK
ERR: 1690 constant 128 overflows tinyint
RS:126|1
OK
RS:Warning|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 129 overflows tinyint
ERR: 1467 Failed to read auto-increment value from storage engine
RS:Error|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 131 overflows tinyint
ERR: 1467 Failed to read auto-increment value from storage engine
RS:Error|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 132 overflows tinyint
OK
RS:Warning|1690|constant 133 overflows tinyint
RS:126|1;127|9
OK
RS:Warning|1690|constant 134 overflows tinyint
RS:126|1;127|101
ERR: 1690 constant 135 overflows tinyint
ERR: 1690 constant 136 overflows tinyint
RS:126|1;127|101
OK
ERR: 1467 Failed to read auto-increment value from storage engine
RS:Error|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 137 overflows tinyint
ERR: 1467 Failed to read auto-increment value from storage engine
RS:Error|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 139 overflows tinyint
ERR: 1467 Failed to read auto-increment value from storage engine
RS:Error|1467|Failed to read auto-increment value from storage engine;Warning|1690|constant 140 overflows tinyint
OK
RS:Warning|1690|constant 141 overflows tinyint
RS:126|1;127|102
OK
RS:Warning|1292|Truncated incorrect DOUBLE value: 'abc'
OK
RS:Warning|1406|Data Too Long, field len 3, data len 6
OK
RS:Warning|1292|Incorrect date value: '2020-13-01'
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
OK
RS:Warning|1265|Data truncated for column '%s' at row %d
