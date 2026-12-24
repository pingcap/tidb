-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:TableReader|10.00|root|partition:p1|data:Selection;└─Selection|10.00|cop[tikv]||eq(test.p.id, 1);└─TableFullScan|10000.00|cop[tikv]|table:p|keep order:false, stats:pseudo
RS:1|1
OK
RS:1|1;2|2;3|3;4|1
OK
RS:1|1;2|2;3|3;4|1;5|104;6|204
RS:5
OK
RS:52
RS:1|1|52;2|2|52;3|3|52;4|4|52;5|5|52;6|6|52
RS:6
RS:9
RS:
RS:9|2
OK
RS:
OK
RS:7|77
RS:18446744073709551615|7
RS:5
RS:Warning|1292|Truncated incorrect INTEGER value: '5x'
RS:<nil>|5
RS:5
RS:2|5
OK
RS:8
