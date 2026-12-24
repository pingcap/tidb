-- gorun 2d5f0e4a879e
OK
OK
RS:      │ └─TableFullScan|10000.00|cop[tikv]|table:u|keep order:true, stats:pseudo;      └─IndexReader(Probe)|10000.00|root||index:IndexFullScan;      ├─TableReader(Build)|10000.00|root||data:TableFullScan;    └─MergeJoin|12500.00|root||left outer join, left side:IndexReader, left key:test.p.c, right key:test.p.id;  └─CTEFullScan|10000.00|root|CTE:x AS y|data:CTE_0;  └─Selection|10000.00|root||eq(test.p.id, Column#9);CTE_0|10000.00|root||Non-Recursive CTE;HashJoin|12500.00|root||inner join, equal:[eq(test.p.id, test.p.id)];│ └─CTEFullScan|10000.00|root|CTE:x AS z|data:CTE_0;└─IndexFullScan|10000.00|cop[tikv]|table:t, index:c(c)|keep order:true, stats:pseudo;└─Projection(Seed Part)|10000.00|root||test.p.id;└─Selection(Probe)|8000.00|root||not(isnull(test.p.id));├─Selection(Build)|8000.00|root||not(isnull(test.p.id))
RS:    │ └─TableFullScan|10000.00|cop[tikv]|table:u|keep order:true, stats:pseudo;    └─IndexReader(Probe)|10000.00|root||index:IndexFullScan;    ├─TableReader(Build)|10000.00|root||data:TableFullScan;  └─MergeJoin|12500.00|root||left outer join, left side:IndexReader, left key:test.p.c, right key:test.p.id;Projection|10000.00|root||test.p.id;└─IndexFullScan|10000.00|cop[tikv]|table:t, index:c(c)|keep order:true, stats:pseudo;└─Selection|10000.00|root||eq(test.p.id, Column#9)
RS:1;3
RS:1;1;3;3
RS:1|1|1|1;3|3|3|3
RS:1|1;3|3
RS:1|1|1|1;3|3|3|3
RS:1|1|1|1;3|3|3|3
RS:1|1;3|3
OK
RS:1;3
RS:1|1;3|3
