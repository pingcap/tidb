-- gorun 2d5f0e4a879e
OK
OK
OK
OK
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 3140 Invalid JSON text: The document root must not be followed by other values.
ERR: 1139 Got error 'error parsing regexp: missing closing ): `hidden(`' from regexp
OK
OK
RS:1;2
RS:Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy';Warning|1292|Truncated incorrect INTEGER value: '12xy'
RS:1;2
RS:1;2
RS:Warning|1292|Truncated incorrect INTEGER value: '12xy'
OK
OK
OK
RS:1|1|XXXXXX|7|{"a":;2|2|XXXXXX|7|[1]
ERR: 1062 Duplicate entry '?' for key 'g.an'
ERR: 1062 Duplicate entry '?' for key 'g.an'
ERR: 1062 Duplicate entry '?' for key 'g.an'
ERR: 1062 Duplicate entry '1-hidden' for key 'g.gs'
ERR: 1062 Duplicate entry '1-hidden' for key 'g.gs'
ERR: 1062 Duplicate entry '1-7' for key 'g.an'
OK
RS:Warning|1062|Duplicate entry '1-hidden' for key 'g.gs'
OK
RS:Warning|1062|Duplicate entry '?' for key 'g.an'
OK
OK
RS:1|1|7;2|2|7;9|5|7
ERR: 1062 Duplicate entry '?' for key 'f.s_'
OK
ERR: 1062 Duplicate entry '?' for key 'f.s_'
OK
ERR: 1062 Duplicate entry '?' for key 'f.s_'
ERR: 1062 Duplicate entry 'hidden' for key 'g.gs2'
ERR: 1105 'CREATE TABLE ... SELECT' is not implemented yet
OK
ERR: 1062 Duplicate entry '?' for key 'h2.PRIMARY'
ERR: 1062 Duplicate entry '?' for key 'h2.PRIMARY'
ERR: 1062 Duplicate entry '?' for key 'h2.PRIMARY'
OK
OK
RS:Warning|1062|Duplicate entry '?' for key 'h2.PRIMARY';Warning|1062|Duplicate entry '?' for key 'h2.PRIMARY'
OK
RS:2;9
OK
ERR: 1062 Duplicate entry '?' for key 'h2.PRIMARY'
OK
RS:Warning|1062|Duplicate entry '?' for key 'h2.PRIMARY'
OK
ERR: 1292 Truncated incorrect DOUBLE value: '?'
RS:Error|1292|Truncated incorrect DOUBLE value: '?'
ERR: 1292 Truncated incorrect INTEGER value: '?'
ERR: 1292 Truncated incorrect INTEGER value: '?'
ERR: 1292 Truncated incorrect DOUBLE value: '?'
RS:  └─Selection_7|10.00|cop[tikv]||eq(test.g.s, ?);Update_4|N/A|root||N/A;└─TableFullScan_6|10000.00|cop[tikv]|table:g|keep order:false, stats:pseudo;└─TableReader_8|10.00|root||data:Selection_7
RS:  └─Selection_7|10.00|cop[tikv]||eq(test.g.s, ?);Delete_3|N/A|root||N/A;└─TableFullScan_6|10000.00|cop[tikv]|table:g|keep order:false, stats:pseudo;└─TableReader_8|10.00|root||data:Selection_7
RS:    └─Selection_17|10.00|cop[tikv]||eq(test.g.s, ?);  └─Projection_7|10.00|cop[tikv]||test.g.id;Insert_1|N/A|root||N/A;└─IndexFullScan_16|10000.00|cop[tikv]|table:g, index:gs(a, s)|keep order:false, stats:pseudo;└─IndexReader_18|10.00|root||index:Projection_7
