-- gorun 2d5f0e4a879e
OK
OK
RS:
OK
RS:Warning|1292|Incorrect date value: '' for column 'y' at row 1;Warning|1292|Incorrect date value: '' for column 'y' at row 2;Warning|1292|Incorrect date value: '' for column 'y' at row 3;Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1366|Incorrect int value: '0' for column 'w' at row 2;Warning|1366|Incorrect int value: '0' for column 'x' at row 2;Warning|1366|Incorrect int value: '1' for column 'w' at row 1;Warning|1366|Incorrect int value: '1' for column 'x' at row 1
RS:1|1a|13|1|1|<nil>;2|zz|14|0|0|<nil>;3|3|15|3|3|<nil>
RS:Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1292|Truncated incorrect INTEGER value: '1a';Warning|1292|Truncated incorrect INTEGER value: 'zz'
RS:13
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
RS:1
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
RS:2
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
OK
RS:Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1292|Truncated incorrect INTEGER value: '1a';Warning|1292|Truncated incorrect INTEGER value: '4b';Warning|1292|Truncated incorrect INTEGER value: '4b'
RS:1|4b
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
OK
RS:1|4b|13|4|4|<nil>;2|zz|14|0|0|<nil>;3|3|15|3|3|<nil>
RS:Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Incorrect datetime value: '2020-2-30';Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1292|Truncated incorrect INTEGER value: '4b';Warning|1292|Truncated incorrect INTEGER value: 'zz'
RS:1
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc';Warning|1292|Truncated incorrect INTEGER value: '4b';Warning|1292|Truncated incorrect INTEGER value: 'zz'
ERR: 1292 Truncated incorrect INTEGER value: '12abc'
RS:Error|1292|Truncated incorrect INTEGER value: '12abc'
ERR: 1292 Truncated incorrect INTEGER value: '12abc'
RS:Error|1292|Truncated incorrect INTEGER value: '12abc'
RS:1|4;3|3
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
RS:  └─TableReader_7|10000.00|root||data:TableFullScan_6;Projection_4|10.00|root||test.g.i;└─Selection_8|10.00|root||eq(test.g.v, 13);└─TableFullScan_6|10000.00|cop[tikv]|table:g|keep order:false, stats:pseudo
RS:Warning|1292|Truncated incorrect INTEGER value: '12abc'
ERR: 1292 Truncated incorrect INTEGER value: '4b'
RS:Error|1292|Truncated incorrect INTEGER value: '4b'
OK
OK
OK
OK
OK
OK
OK
RS:1|1
OK
RS:1|1;2|<nil>;3|<nil>
RS:
OK
OK
RS:1|1
OK
RS:1|1;2|<nil>;3|<nil>
OK
OK
RS:1|1
OK
RS:2|<nil>;3|<nil>
OK
OK
RS:1|1
OK
RS:2|<nil>;3|<nil>
OK
OK
RS:1|1
OK
RS:1|1;2|<nil>;3|<nil>
OK
RS:
RS:
