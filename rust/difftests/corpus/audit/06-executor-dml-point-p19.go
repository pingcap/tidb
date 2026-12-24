-- gorun 2d5f0e4a879e
OK
OK
RS:  └─Limit|2.00|cop[tikv]||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─IndexRangeScan|2.00|cop[tikv]|table:t, index:iab(a, b)|range:[1,1], keep order:true, stats:pseudo;└─IndexReader|2.00|root||index:Limit
RS:  └─Limit|2.00|cop[tikv]||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─IndexFullScan|2.00|cop[tikv]|table:t, index:ib(b)|keep order:true, stats:pseudo;└─IndexReader|2.00|root||index:Limit
RS:1|1;1|3
RS:<nil>
RS:5
RS:<nil>
RS:7
RS:1|1;1|2;1|3;5|4;5|5;<nil>|6;<nil>|7
