-- gorun 2d5f0e4a879e
OK
OK
ERR: 1048 Column 'c' cannot be null
OK
RS:Warning|1048|Column 'c' cannot be null
RS:1|1|2|2;2|2|4|4;3|<nil>|0|<nil>
OK
ERR: 1048 Column 'c' cannot be null
OK
RS:Warning|1048|Column 'c' cannot be null
RS:1|<nil>|0|<nil>;2|2|4|4;3|5|8|10
ERR: 1048 Column 'c' cannot be null
RS:1|<nil>|0|<nil>;2|2|4|4;3|5|8|10
OK
RS:10|3|13|6;1|<nil>|0|<nil>;2|2|4|4;3|5|8|10
OK
ERR: 3105 The value specified for generated column 'c' in table 'g' is not allowed.
ERR: 3105 The value specified for generated column 'c' in table 'g' is not allowed.
ERR: 3105 The value specified for generated column 'c' in table 'g' is not allowed.
ERR: 1364 Field 'c' doesn't have a default value
OK
RS:10|3|13|6;11|3|14|6;12|3|15|6;1|<nil>|0|<nil>;20|-1|19|-2;2|2|4|4;3|5|8|10
RS:-1
OK
ERR: 1406 Data too long for column 'd' at row 2
OK
RS:Warning|1264|Out of range value for column 'b' at row 3;Warning|1264|Out of range value for column 'c' at row 3;Warning|1406|Data too long for column 'd' at row 2;Warning|1406|Data too long for column 'd' at row 3
RS:1|2|3|1xx;2147483647|2147483647|2147483647|214;22|23|24|22x
ERR: 1406 Data too long for column 'd' at row 1
OK
RS:Warning|1406|Data Too Long, field len 3, data len 4
RS:2147483647|2147483647|2147483647|214;22|23|24|22x;33|34|35|33x
OK
RS:2147483647|2147483647|2147483647|214;22|23|24|22x;33|34|35|33x
OK
RS:2147483647|2147483647|2147483647|214;22|23|24|22x;33|34|35|33x
OK
OK
OK
OK
OK
OK
OK
RS:5
RS:1|11;2|21;3|30
RS:1|1|10;2|1|10;3|2|20;4|<nil>|400
OK
RS:6
RS:1|0;2|0;3|0
RS:1|1|11;2|1|11;3|2|21;4|<nil>|400
OK
RS:6
RS:1|10;2|10;3|10
OK
RS:4
RS:1|20;2|20;3|11
OK
ERR: 1706 Primary key/partition key update is not allowed since the table is updated both as 'a' and 'b'.
OK
RS:0
RS:2|20;3|11;5|20
RS:1|1|11;2|1|11;3|2|21;4|<nil>|400
OK
OK
RS:0
OK
RS:1|1|11;2|1|11;3|2|22;4|<nil>|401
OK
RS:1|1|11;2|1|11;3|2|1;4|<nil>|401
ERR: 1062 Duplicate entry '2' for key 'm2.PRIMARY'
OK
RS:2|1|11;3|1|11;4|2|1;5|<nil>|401
OK
RS:Warning|1062|Duplicate entry '5' for key 'm2.PRIMARY';Warning|1062|Duplicate entry '5' for key 'm2.PRIMARY';Warning|1062|Duplicate entry '5' for key 'm2.PRIMARY'
RS:2|1|11;3|1|11;4|2|1;5|<nil>|401
OK
ERR: 1292 Truncated incorrect INTEGER value: 'x'
OK
RS:Warning|1292|Truncated incorrect INTEGER value: 'x'
ERR: 1264 Out of range value for column 'mid' at row 1
OK
RS:Warning|1690|constant 99999999999 overflows int;Warning|1690|constant 99999999999 overflows int;Warning|1690|constant 99999999999 overflows int;Warning|1690|constant 99999999999 overflows int
ERR: 1365 Division by 0
RS:Error|1365|Division by 0
RS:2|2147483647|11;3|2147483647|11;4|2147483647|1;5|2147483647|401
ERR: 1062 Duplicate entry '1' for key 'm1.PRIMARY'
OK
RS:Warning|1062|Duplicate entry '1' for key 'm1.PRIMARY';Warning|1062|Duplicate entry '1' for key 'm1.PRIMARY'
OK
RS:101|4
OK
RS:101|6
OK
RS:101|6;102|11;103|11;104|1;105|401
ERR: 1054 Unknown column 'new.v' in 'field list'
ERR: 1054 Unknown column 'y' in 'field list'
RS:101|6;102|11;103|11;104|1;105|401
OK
OK
OK
RS:101|6;102|11;103|11;104|1;105|401;10|1;11|12;9|10
