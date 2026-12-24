-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1|1|1;2|2|2|2
RS:Warning|1815|The INDEX MERGE JOIN hint is deprecated for usage, try other hints.
RS:MergeJoin|12487.50|root||inner join, left key:test.a.k, right key:test.b.k;│ └─IndexFullScan|9990.00|cop[tikv]|table:b, index:k(k)|keep order:true, stats:pseudo;└─IndexFullScan|9990.00|cop[tikv]|table:a, index:k(k)|keep order:true, stats:pseudo;└─IndexReader(Probe)|9990.00|root||index:IndexFullScan;├─IndexReader(Build)|9990.00|root||index:IndexFullScan
