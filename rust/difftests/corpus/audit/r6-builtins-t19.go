-- gorun 2d5f0e4a879e
OK
OK
OK
RS:1|"\"a\""|"$.a";2|"{\"a\":1}"|"$.b";3|<nil>|"$";4|"\\"|"$[0]"
RS:"a\tb<>&u2028x7f"|"\u0000\u001a\bf"|225C753230323822
OK
RS:1|"\"a\"";2|"{\"a\":1}";3|<nil>;4|"\\"
RS:1|<nil>|<nil>;2|<nil>|"$[0]";3|<nil>|<nil>;4|<nil>|<nil>
OK
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>
RS:1|{"a": [1, 2, "\"a\""], "b": "x|%"}|[{"a": [1, 2, {"a": [1, 2], "b": "x|%"}], "b": "x|%"}, 1];2|["x%", "xa"]|["x%", "xa", 1];3|["q", null]|["q", "q", 1];4|[[1, "\\"], 2]|[[1, [[1], 2]], 2, 1]
OK
RS:1|{"a": [1, 2, "\"a\""], "b": "x|%"};2|["x%", "xa"];3|["q", null];4|[[1, "\\"], 2]
OK
RS:1|{"a": [1, 2], "b": "x|%"};2|["{\"a\":1}", ["x%", "xa"], "x%", "xa"];3|"q";4|["\\", [[1], 2], [1], 2]
RS:<nil>|<nil>|<nil>
ERR: 3143 Invalid JSON path expression. The error is around character position 1.
ERR: 3149 In this situation, path expressions may not contain the * and ** tokens or an array range.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
RS:3|1|2|1
RS:1|1|<nil>|<nil>
RS:1|0|0|0|1|1|0|0
RS:0|0|0|1|0
ERR: 3853 Invalid JSON type in argument 1 to function json_schema_valid; an object is required.
ERR: 3853 Invalid JSON type in argument 1 to function json_schema_valid; an error unmarshaling type from json: "nope" is not a valid type is required.
ERR: 3141 Invalid JSON text in argument 1 to function json_schema_valid: "The document is empty." at position 0.
ERR: 3141 Invalid JSON text in argument 2 to function json_schema_valid: "The document is empty." at position 0.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
RS:1|0;2|1;3|0;4|1
RS:<nil>|[1]|1|{"a": {"c": 2}}
RS:2|1|<nil>|<nil>|<nil>
RS:1|0|<nil>|1|1|1
RS:1|1|1|0|0
RS:1.8446744073709552e19|100.0|1.2345678901234568e29|0.1|{"a": 2}|"😀"
ERR: 3146 Invalid data type for JSON data in argument 1 to function json_type; a JSON string or JSON type is required.
OK
OK
RS:[1, "x"]|{"a": 1.5}|{"a":[1,"x"]}|1
RS:<nil>|{"a": null}|<nil>|<nil>
RS:[1, "x"]|{"a": "base64:type253:MQ=="}|$.a|1
