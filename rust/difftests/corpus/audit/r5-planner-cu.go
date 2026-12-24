-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
RS:1|1;2|1;3|0;4|0
RS:1|1;2|1;3|0;4|0
RS:1|2;2|0;3|0;4|0
RS:1|1;2|0;3|0;4|0
RS:3|XY
RS:1|1;2|1;3|0;4|0
RS:1|1
RS:MergeJoin_12|10000.00|root||inner join, left key:test.u.id, right key:test.w.id;│   └─TableFullScan_28|10000.00|cop[tikv]|table:w|keep order:true, stats:pseudo;│ └─TableReader_29|10000.00|root||data:TableFullScan_28;└─TableFullScan_25|10000.00|cop[tikv]|table:u|keep order:true, stats:pseudo;└─TableReader_26(Probe)|10000.00|root||data:TableFullScan_25;├─Selection_27(Build)|8000.00|root||eq(convert(test.w.s, "gbk"), "abc")
RS:1|1
RS:3|<nil>;4|<nil>
RS:
RS:1
RS:abc|1
RS:<nil>;XY;XY;abc;abc;q
RS:1;2;3;4
RS:1;2
OK
OK
RS:1
OK
RS:2
RS:2
OK
RS:2|XY
OK
RS:1|abc
OK
OK
RS:1
OK
RS:1|abc|1;2|XY|1;3|<nil>|0;4|q|0
OK
OK
RS:abc|abc|abc
RS:abc|abc|abc
RS:Selection_5|8000.00|root||eq(convert(test.g.a, "gbk"), "abc");└─TableFullScan_6|10000.00|cop[tikv]|table:g|keep order:false, stats:pseudo;└─TableReader_7|10000.00|root||data:TableFullScan_6
ERR: 1054 Unknown column 's' in 'field list'
ERR: 1054 Unknown column 'zz' in 'field list'
ERR: 1054 Unknown column 's' in 'field list'
RS:<nil>;<nil>;<nil>;<nil>
ERR: 1235 This version of TiDB doesn't yet support 'Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions'
RS:1|abc|1;2|XY|2
RS:0|0|0;0|0|0;0|0|0;<nil>|0|0
