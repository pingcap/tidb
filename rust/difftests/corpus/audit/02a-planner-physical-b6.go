-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1;2|1;3|1;<nil>|2
RS:
RS:    └─StreamAgg|3.00|cop[tikv]||group by:test.sk.a, funcs:min(test.sk.b)->Column#13;  └─IndexReader|3.00|root||index:StreamAgg;Projection|3.00|root||test.sk.a, Column#6;└─IndexFullScan|9.00|cop[tikv]|table:sk, index:iab(a, b)|keep order:true;└─StreamAgg|3.00|root||group by:test.sk.a, funcs:min(Column#13)->Column#6, funcs:firstrow(test.sk.a)->test.sk.a
RS:  └─StreamAgg|3.00|cop[tikv]||group by:test.sk.a, ;StreamAgg|3.00|root||group by:test.sk.a, funcs:firstrow(test.sk.a)->test.sk.a;└─IndexFullScan|9.00|cop[tikv]|table:sk, index:iab(a, b)|keep order:true;└─IndexReader|3.00|root||index:StreamAgg
RS:  └─StreamAgg|3.00|cop[tikv]||group by:test.sk.a, ;StreamAgg|3.00|root||group by:test.sk.a, funcs:firstrow(test.sk.a)->test.sk.a;└─IndexFullScan|9.00|cop[tikv]|table:sk, index:iab(a, b)|keep order:true;└─IndexReader|3.00|root||index:StreamAgg
RS:
RS:  └─StreamAgg|3.00|cop[tikv]||group by:test.sk.a, ;StreamAgg|3.00|root||group by:test.sk.a, funcs:firstrow(test.sk.a)->test.sk.a;└─IndexFullScan|9.00|cop[tikv]|table:sk, index:iab(a, b)|keep order:true;└─IndexReader|3.00|root||index:StreamAgg
RS:
RS:1;2;3;<nil>
RS:Warning|1815|skip_scan(test.sk, nosuch) is inapplicable because the named index is unavailable
RS:1;2;3;<nil>
RS:Warning|1815|skip_scan(test.sk, iab) conflicts with no_skip_scan(test.sk)
RS:1;2;3
RS:
OK
OK
OK
OK
OK
OK
RS:1;2
RS:1;2
OK
RS:3
OK
RS:3;4
OK
OK
RS:1;2
RS:1;2
OK
RS:3
OK
OK
