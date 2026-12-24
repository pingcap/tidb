-- gorun 2d5f0e4a879e
OK
OK
OK
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:IndexLookUp|10.00|root||;└─TableRowIDScan(Probe)|10.00|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:x(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:x(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:Warning|1105|invalid HYPO_INDEX hint: can't find column nosuch in table test.t
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t1, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:IndexReader|10.00|root||index:Projection;└─IndexRangeScan|10.00|cop[tikv]|table:t, index:hx(c)|range:["a","a"], keep order:false, stats:pseudo;└─Projection|10.00|cop[tikv]||test.t.a
RS:Warning|1105|Invalid HYPO_INDEX hint, valid usage: HYPO_INDEX(tableName, indexName, cols...)
RS:1
RS:Warning|1105|can only use HYPO_INDEX hint in explain-statements
