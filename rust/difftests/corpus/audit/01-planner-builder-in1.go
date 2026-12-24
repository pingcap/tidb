-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:4
RS:1
RS:1
RS:1
RS:1
RS:1;2;3;4
RS:IndexJoin|9.99|root||inner join, inner:TableReader, outer key:test.t_inner.b, inner key:test.t_outer.id, equal cond:eq(test.t_inner.b, test.t_outer.id);│     └─TableFullScan|10000.00|cop[tikv]|table:t_inner|keep order:false, stats:pseudo;│   └─Selection|9.99|cop[tikv]||eq(test.t_inner.a, 0), not(isnull(test.t_inner.b));│ └─TableReader|9.99|root||data:Selection;└─TableRangeScan|7.99|cop[tikv]|table:t_outer|range: decided by [test.t_inner.b], keep order:false, stats:pseudo;└─TableReader(Probe)|7.99|root||data:TableRangeScan;├─HashAgg(Build)|7.99|root||group by:test.t_inner.a, test.t_inner.b, funcs:firstrow(test.t_inner.b)->test.t_inner.b
OK
RS:11;2;3;4
OK
RS:1
