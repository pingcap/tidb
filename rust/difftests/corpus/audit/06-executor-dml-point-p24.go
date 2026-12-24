-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:1|1;2|2;3|2
RS:MergeJoin|12487.50|root||inner join, left key:test.t.a, right key:test.s.a;│ └─IndexFullScan|9990.00|cop[tikv]|table:s, index:ia(a)|keep order:true, stats:pseudo;└─IndexFullScan|9990.00|cop[tikv]|table:t, index:ia(a)|keep order:true, stats:pseudo;└─IndexReader(Probe)|9990.00|root||index:IndexFullScan;├─IndexReader(Build)|9990.00|root||index:IndexFullScan
RS:Warning|1815|The INDEX MERGE JOIN hint is deprecated for usage, try other hints.
RS:1|<nil>;2|2;3|2;4|<nil>;5|<nil>
RS:1|<nil>;2|<nil>;3|3;4|<nil>;5|<nil>
RS:2|2;3|3;5|<nil>
RS:
RS:1|3;2|3;3|3;4|<nil>;5|<nil>
RS:1|1|a;2|2|b;3|2|c
OK
OK
RS:1|1|a|1|1;2|2|b|2|2
RS:1|1|a|1|1;2|2|b|2|2
RS:1|1|a|1|1;2|2|b|2|2;3|2|c|<nil>|<nil>;4|<nil>|<nil>|<nil>|<nil>;5|5|e|<nil>|<nil>
OK
OK
OK
RS:1|1|a|1|1;2|2|b|2|2
OK
OK
RS:3|2|c|3|3
OK
RS:
RS:
RS:4|<nil>|<nil>;5|5|e
RS:1;2;3
RS:1;1;2;2;3;3;4;4;5
RS:1|1|a
RS:1|1|a
RS:1|1|a;2|2|b;3|2|c;4|<nil>|<nil>;5|5|e
RS:1|1|a;2|2|b;3|2|c;4|<nil>|<nil>;5|5|e
RS:1|1|a|1|1|A;2|2|b|2|2|B;3|2|c|3|3|c;4|<nil>|<nil>|4|<nil>|<nil>
RS:1|1|a|1|1|A;2|2|b|2|2|B;3|2|c|3|3|c;4|<nil>|<nil>|4|<nil>|<nil>
ERR: 1109 Unknown table 'y' in locking clause
OK
RS:1|1|a
RS:1|1|a;2|2|b;3|2|c;4|<nil>|<nil>;5|5|e
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 30 near "wait 1"
OK
RS:1|1|a;2|2|b;3|2|c;4|<nil>|<nil>;5|5|e
OK
OK
OK
