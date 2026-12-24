-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
RS:
RS:1
RS:2
RS:
RS:1
RS:1
RS:
RS:
RS:Point_Get|1.00|root|table:dm, index:a(a)|
RS:  ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:dn, index:a(a)|range:[0000-00-00 00:00:00,0000-00-00 00:00:00], keep order:false, stats:pseudo;Projection|10.00|root||test.dn.b;└─IndexLookUp|10.00|root||;└─TableRowIDScan(Probe)|10.00|cop[tikv]|table:dn|keep order:false, stats:pseudo
RS:
RS:2
RS:2
RS:2
OK
RS:1
RS:1
OK
ERR: 1292 Truncated incorrect time value: '2020-01-01'
ERR: 1292 Truncated incorrect time value: '2020-01-01'
ERR: 1292 Truncated incorrect time value: '2020-01-01'
RS:1
RS:Warning|1292|Truncated incorrect time value: '2020-01-01'
RS:1
RS:Warning|1292|Truncated incorrect time value: '2020-01-01'
RS:  └─Selection|8000.00|cop[tikv]||eq(test.tt.a, cast("2020-01-01", time(6)));Update|N/A|root||N/A;└─TableFullScan|10000.00|cop[tikv]|table:tt|keep order:false, stats:pseudo;└─TableReader|8000.00|root||data:Selection
ERR: 1292 Truncated incorrect time value: '2020-01-01'
ERR: 1292 Truncated incorrect time value: 'abc'
ERR: 1292 Truncated incorrect time value: '01:99:00'
ERR: 1292 Truncated incorrect time value: '999:00:00'
ERR: 1292 Truncated incorrect time value: '2020-01-01'
ERR: 1292 Truncated incorrect time value: '2020-01-01'
RS:1;2
