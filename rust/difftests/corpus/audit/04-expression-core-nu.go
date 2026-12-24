-- gorun 2d5f0e4a879e
OK
OK
RS:3;4;5
RS:3;5
RS:
RS:  └─Selection_37(Probe)|0.27|cop[tikv]||ne(test.t.c, "x"), not(like(test.t.c, "q%", 92));  ├─IndexRangeScan_34(Build)|0.10|cop[tikv]|table:t, index:iac(a, c, k)|range:[1 "q",1 "q"], keep order:true, stats:pseudo;  ├─IndexRangeScan_35(Build)|0.10|cop[tikv]|table:t, index:ibc(b, c, k)|range:[1 "q",1 "q"], keep order:true, stats:pseudo;Limit_15|1.00|root||offset:0, count:5;└─IndexMerge_38|0.27|root||type: union;└─TableRowIDScan_36|2.00|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:4
RS:3;4
RS:
RS:4
