-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
RS:
RS:
RS:1
RS:1
RS:  └─Selection|8000.00|cop[tikv]||eq(cast(test.n.e, json BINARY), cast(cast(1, json BINARY), json BINARY));IndexReader|8000.00|root||index:Projection;└─IndexFullScan|10000.00|cop[tikv]|table:n, index:e(e)|keep order:false, stats:pseudo;└─Projection|8000.00|cop[tikv]||test.n.id
OK
RS:1
RS:
OK
RS:1
RS:
