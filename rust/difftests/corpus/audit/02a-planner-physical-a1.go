-- gorun 2d5f0e4a879e
OK
OK
OK
RS:IndexReader|5.00|root||index:IndexFullScan;└─IndexFullScan|5.00|cop[tikv]|table:t, index:ia(a)|keep order:true
RS:  └─Limit|2.00|cop[tikv]||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─IndexFullScan|2.00|cop[tikv]|table:t, index:ia(a)|keep order:true;└─IndexReader|2.00|root||index:Limit
RS:  └─Limit|2.00|cop[tikv]||offset:0, count:2;Limit|2.00|root||offset:0, count:2;└─IndexFullScan|2.00|cop[tikv]|table:t, index:ia(a)|keep order:true;└─IndexReader|2.00|root||index:Limit
RS:1;2
OK
OK
OK
OK
RS:1|1|1
RS:1|1|1
OK
RS:1|1|1
RS:1|1|1
RS:
