-- gorun 2d5f0e4a879e
OK
OK
RS:  └─Selection|24.99|cop[tikv]||not(isnull(test.t.g));IndexJoin|24.99|root||left outer join, inner:IndexReader, left side:Projection, outer key:test.t.g, inner key:test.t.g, equal cond:eq(test.t.g, test.t.g);│   └─TableRowIDScan(Probe)|19.99|cop[tikv]|table:x|keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:x, index:ia(a)|range:[1,1], keep order:false, stats:pseudo;│   ├─IndexRangeScan(Build)|10.00|cop[tikv]|table:x, index:ud(d)|range:[2,2], keep order:false, stats:pseudo;│ └─IndexMerge|19.99|root||type: union;└─IndexRangeScan|25.01|cop[tikv]|table:y, index:ig(g)|range: decided by [eq(test.t.g, test.t.g)], keep order:false, stats:pseudo;└─IndexReader(Probe)|24.99|root||index:Selection;├─Projection(Build)|19.99|root||test.t.id, test.t.a, test.t.d, test.t.g
RS:1|1|1;1|2|2;1|3|3;2|1|1;2|2|2;2|3|3
RS:1|1|1;1|2|2;1|3|3;2|1|1;2|2|2;2|3|3
