-- gorun 2d5f0e4a879e
RS:ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION
OK
OK
OK
RS:
RS:1|3132FF|3132|3;2|FF|FF|1;3|2D352EFF|2D35|4;4|31FF32|31FF|3
RS:Warning|1406|Data Too Long, field len 2, data len 3;Warning|1406|Data Too Long, field len 2, data len 3;Warning|1406|Data Too Long, field len 2, data len 4;Warning|3854|Cannot convert string '-5.\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '-5.\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '-5.\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '12\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '12\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '12\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '1\xFF2' from binary to utf8mb4;Warning|3854|Cannot convert string '1\xFF2' from binary to utf8mb4;Warning|3854|Cannot convert string '1\xFF2' from binary to utf8mb4;Warning|3854|Cannot convert string '\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '\xFF' from binary to utf8mb4
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>
RS:
RS:1|12|12|12.00|12|12|24|12;2|0|0|0.00|0|0|0|0;3|-5|18446744073709551611|-5.00|-5|-5|-10|18446744073709551611;4|1|1|1.00|1|1|2|1
RS:Warning|1265|Data truncated for column '%s' at row %d;Warning|1265|Data truncated for column '%s' at row %d;Warning|1265|Data truncated for column '%s' at row %d;Warning|1292|Truncated incorrect DECIMAL value: '�';Warning|1292|Truncated incorrect DOUBLE value: '-5.�';Warning|1292|Truncated incorrect DOUBLE value: '-5.�';Warning|1292|Truncated incorrect DOUBLE value: '-5.�';Warning|1292|Truncated incorrect DOUBLE value: '12�';Warning|1292|Truncated incorrect DOUBLE value: '12�';Warning|1292|Truncated incorrect DOUBLE value: '12�';Warning|1292|Truncated incorrect DOUBLE value: '1�2';Warning|1292|Truncated incorrect DOUBLE value: '1�2';Warning|1292|Truncated incorrect DOUBLE value: '1�2';Warning|1292|Truncated incorrect DOUBLE value: '�';Warning|1292|Truncated incorrect DOUBLE value: '�';Warning|1292|Truncated incorrect DOUBLE value: '�';Warning|1292|Truncated incorrect INTEGER value: '-5.�';Warning|1292|Truncated incorrect INTEGER value: '-5.�';Warning|1292|Truncated incorrect INTEGER value: '-5.�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect INTEGER value: '1�2';Warning|1292|Truncated incorrect INTEGER value: '1�2';Warning|1292|Truncated incorrect INTEGER value: '1�2';Warning|1292|Truncated incorrect INTEGER value: '�';Warning|1292|Truncated incorrect INTEGER value: '�';Warning|1292|Truncated incorrect INTEGER value: '�';Warning|8031|Cast to unsigned converted negative integer to it's positive complement
RS:1|0|0|0.0|61;2|0|0|0.0|63;3|12|12|12.0|3132FF;4|1|1|1.0|31
RS:3224319|3224319|12|3132
RS:Warning|3854|Cannot convert string '12\xFF' from binary to utf8mb4;Warning|3854|Cannot convert string '12\xFF' from binary to utf8mb4
RS:12
RS:12|12.0|12|12|12|00:00:12|12
RS:Warning|1292|Truncated incorrect DECIMAL value: '12�';Warning|1292|Truncated incorrect DOUBLE value: '12�';Warning|1292|Truncated incorrect DOUBLE value: '12�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect INTEGER value: '12�';Warning|1292|Truncated incorrect time value: '12�'
OK
OK
OK
OK
OK
OK
OK
OK
RS:Warning|1292|Incorrect datetime value: '12�'
RS:1|12|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;2|<nil>|12|<nil>|<nil>|<nil>|<nil>|<nil>;3|<nil>|<nil>|12.00|<nil>|<nil>|<nil>|<nil>;4|<nil>|<nil>|<nil>|12|<nil>|<nil>|<nil>;5|<nil>|<nil>|<nil>|<nil>|2012|<nil>|<nil>;6|<nil>|<nil>|<nil>|<nil>|<nil>|00:00:12|<nil>;7|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|0000-00-00 00:00:00
ERR: 1105 cannot convert datum from bit/hex literal to type time
RS:Error|1105|cannot convert datum from bit/hex literal to type time;Warning|1264|Out of range value for column 'y' at row 1
RS:1|12|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>;2|<nil>|12|<nil>|<nil>|<nil>|<nil>|<nil>;3|<nil>|<nil>|12.00|<nil>|<nil>|<nil>|<nil>;4|<nil>|<nil>|<nil>|12|<nil>|<nil>|<nil>;5|<nil>|<nil>|<nil>|<nil>|2012|<nil>|<nil>;6|<nil>|<nil>|<nil>|<nil>|<nil>|00:00:12|<nil>;7|<nil>|<nil>|<nil>|<nil>|<nil>|<nil>|0000-00-00 00:00:00
RS:1
RS:1
RS:1;3;4
RS:8|2|18446744073709551615|12
RS:1|1|1|0|1;2|0|0|1|0;3|1|1|0|1;4|1|1|0|1
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
OK
RS:1|12|12|12.00|12|12|24|12;2|0|0|0.00|0|0|0|0;3|-5|18446744073709551611|-5.00|-5|-5|-10|18446744073709551611;4|1|1|1.00|1|1|2|1
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
