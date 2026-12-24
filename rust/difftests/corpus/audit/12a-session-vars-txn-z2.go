-- gorun 2d5f0e4a879e
OK
OK
RS:    └─Selection|8000.00|cop[tikv]||eq(test.t.d, cast("0000-00-00", datetime(6) BINARY));  └─Projection|8000.00|cop[tikv]||test.t._tidb_rowid;Delete|N/A|root||N/A;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader|8000.00|root||data:Projection
RS:TableDual|0.00|root||rows:0
RS:    └─Selection|10.00|cop[tikv]||eq(test.t.d, 2020-01-01 00:00:00.000000);  └─Projection|10.00|cop[tikv]||test.t._tidb_rowid;Delete|N/A|root||N/A;└─TableFullScan|10000.00|cop[tikv]|table:t|keep order:false, stats:pseudo;└─TableReader|10.00|root||data:Projection
ERR: 1292 Incorrect datetime value: '0000-00-00 00:00:00.000000'
OK
OK
ERR: 1292 Incorrect datetime value: '0000-00-00 00:00:00.000000'
OK
RS:1|0000-00-00|0000-00-00 00:00:00;2|2020-01-01|2020-01-01 00:00:00
RS:
