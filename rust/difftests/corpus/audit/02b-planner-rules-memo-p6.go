-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1;2|1;3|1
RS:1|1;3|1
RS:1|1;2|1;3|1
RS:1|1;2|1;3|1
RS:1|1
RS:1|2;1|3;2|2;2|3;3|2;3|3;4|4
RS:1|1
RS:1|1;2|1;3|1
RS:1|1;1|2;1|3;2|1;2|2;2|3;3|1;3|2;3|3
RS:1|1;2|1;3|1
RS:1|1;2|1;3|1;4|<nil>
RS:1|1;1|2;1|3;2|<nil>;3|<nil>;4|<nil>
RS:1|1;2|1;3|1
RS:1;2;3
RS:1;2;3
RS:    └─Selection|9990.00|cop[tikv]||not(isnull(test.t.s));  │   └─TableFullScan|10000.00|cop[tikv]|table:y|keep order:false, stats:pseudo;  │ └─Selection|8991.00|cop[tikv]||like(test.t.s, "_", 92), not(isnull(test.t.s));  └─TableReader(Probe)|9990.00|root||data:Selection;  ├─TableReader(Build)|8991.00|root||data:Selection;Projection|11238.75|root||test.t.a, test.t.a;└─HashJoin|11238.75|root||inner join, equal:[eq(test.t.s, test.t.s)];└─TableFullScan|10000.00|cop[tikv]|table:x|keep order:false, stats:pseudo
