-- gorun 2d5f0e4a879e
OK
OK
RS:1|0|INTEGER;2|0|INTEGER;3|-0.0|DOUBLE;4|0.0|DOUBLE;5|[0]|ARRAY;6|[1]|ARRAY;7|[1, 2]|ARRAY;8|{"a": 1, "b": 2}|OBJECT
RS:2
RS:1;2;3;4
RS:1|3;3|1;5|1;6|1;7|1;8|1
RS:1|<nil>|<nil>|<nil>|<nil>;2|<nil>|<nil>|<nil>|<nil>;3|<nil>|<nil>|<nil>|<nil>;4|<nil>|<nil>|<nil>|<nil>;5|<nil>|<nil>|<nil>|<nil>;6|<nil>|<nil>|<nil>|<nil>;7|[1, 2]|1|<nil>|<nil>;8|<nil>|<nil>|<nil>|<nil>
RS:1|0;2|0;3|0;4|0;5|0;6|0;7|1;8|0
RS:7
RS:1|0;2|0;3|-0.0;4|0.0;5|[0];6|[1];7|[1, 2];8|{"a": 9, "b": 2}
RS:1|<nil>;2|<nil>;3|<nil>;4|<nil>;5|<nil>;6|<nil>;7|<nil>;8|[1, 2]
RS:1|0;2|0;3|-0.0;4|0.0;5|[0];6|[1];7|[1, 2];8|{"a": 1, "b": 2}
OK
RS:{"a": 9, "b": 2}
RS:<nil>
RS:0|INTEGER|[0]|0
RS:1|1;1|2;1|4;2|1;2|2;2|4;3|3;4|1;4|2;4|4
RS:1|1;1|2;1|3;1|4;2|1;2|2;2|3;2|4;3|1;3|2;3|3;3|4;4|1;4|2;4|3;4|4
RS:1|1;1|2;1|4;2|1;2|2;2|4;3|3;4|1;4|2;4|4
RS:    └─Selection|8000.00|cop[tikv]||not(isnull(cast(test.t.j, var_string(4294967295))));  └─TableReader|8000.00|root||data:Selection;MergeJoin|10000.00|root||inner join, left key:test.t.j, right key:test.t.j;│     └─TableFullScan|10000.00|cop[tikv]|table:b|keep order:false, stats:pseudo;│   └─Selection|8000.00|cop[tikv]||not(isnull(cast(test.t.j, var_string(4294967295))));│ └─TableReader|8000.00|root||data:Selection;└─Sort(Probe)|8000.00|root||test.t.j;└─TableFullScan|10000.00|cop[tikv]|table:a|keep order:false, stats:pseudo;├─Sort(Build)|8000.00|root||test.t.j
