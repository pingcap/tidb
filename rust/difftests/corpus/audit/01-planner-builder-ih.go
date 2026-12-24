-- gorun 2d5f0e4a879e
OK
OK
OK
OK
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ibc(b, c)|range:[1,1], keep order:false, stats:pseudo
ERR: 1176 Key 'i' doesn't exist in table 't'
ERR: 1176 Key 'big' doesn't exist in table 't'
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:big1(d)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:big2(d, c)|range:(0,+inf], keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.d, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ibc(b, c)|range:[1,1], keep order:false, stats:pseudo
ERR: 1176 Key 'i' doesn't exist in table 't'
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:Point_Get|root|table:t|handle:1
ERR: 1176 Key 'inv' doesn't exist in table 't'
ERR: 1176 Key 'nosuch' doesn't exist in table 't'
ERR: 1176 Key 'nosuch' doesn't exist in table 't'
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 61 near "use index(ic) where b=1 and c=1"
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.c, 1);└─TableRowIDScan|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.b, 1);└─TableRowIDScan|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ic(c)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.c, 1);└─TableRowIDScan|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1), eq(test.t.c, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ibc(b, c)|range:[1 1,1 1], keep order:false, stats:pseudo
RS:
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.c, 1);└���TableRowIDScan|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ibc(b, c)|range:[1 1,1 1], keep order:false, stats:pseudo
RS:Warning|1176|Key 'i' doesn't exist in table 't'
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.c, 1);└─TableRowIDScan|cop[tikv]|table:x|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:x, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:x|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:x, index:ibc(b, c)|range:[1 1,1 1], keep order:false, stats:pseudo
RS:Warning|1815|use_index(test.t, ib) is inapplicable, check whether the table(test.t) exists
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.t.c, 1);└─TableRowIDScan|cop[tikv]|table:x|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:x, index:ib(b)|range:[1,1], keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.cl.b, 1);└─TableFullScan|cop[tikv]|table:cl|keep order:false, stats:pseudo
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.cl.b, 1);└─TableFullScan|cop[tikv]|table:cl|keep order:false, stats:pseudo
RS:Point_Get|root|table:cl, clustered index:PRIMARY(a)|
RS:Point_Get|root|table:cl, clustered index:PRIMARY(a)|
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.nc.b, 1);└─TableRowIDScan|cop[tikv]|table:nc|keep order:false, stats:pseudo;├─IndexFullScan(Build)|cop[tikv]|table:nc, index:PRIMARY(a)|keep order:false, stats:pseudo
RS:Point_Get|root|table:nc, index:PRIMARY(a)|
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.nc.a, "1");└─TableFullScan|cop[tikv]|table:nc|keep order:false, stats:pseudo
RS:IndexLookUp|root||;└─Selection(Probe)|cop[tikv]||eq(test.nc.a, "1");└─TableRowIDScan|cop[tikv]|table:nc|keep order:false, stats:pseudo;├─IndexFullScan(Build)|cop[tikv]|table:nc, index:ib(b)|keep order:false, stats:pseudo
RS:Point_Get|root|table:t|handle:1
RS:IndexLookUp|root||;│ └─IndexFullScan|cop[tikv]|table:t, index:ib(b)|keep order:false, stats:pseudo;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─Selection(Build)|cop[tikv]||eq(test.t.a, 1)
RS:  └─Limit|cop[tikv]||offset:0, count:1;Limit|root||offset:0, count:1;└─IndexRangeScan|cop[tikv]|table:t, index:ib(b)|range:(0,+inf], keep order:true, stats:pseudo;└─IndexReader|root||index:Limit
RS:  └─TopN|cop[tikv]||test.t.b, offset:0, count:1;TopN|root||test.t.b, offset:0, count:1;└─IndexRangeScan|cop[tikv]|table:t, index:ib(b)|range:(0,+inf], keep order:false, stats:pseudo;└─IndexReader|root||index:TopN
RS:IndexLookUp|root||;│ └─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;│ ├─IndexRangeScan(Build)|cop[tikv]|table:t, index:ib(b)|range:[1,1], keep order:false, stats:pseudo;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─LocalIndexLookUp(Build)|cop[tikv]||index handle offsets:[1]
RS:
RS:TableReader|root||data:Selection;└─Selection|cop[tikv]||eq(test.t.b, 1);└─TableFullScan|cop[tikv]|table:t|keep order:false, stats:pseudo
RS:Warning|1815|hint INDEX_LOOKUP_PUSHDOWN cannot be inapplicable, NO_INDEX_LOOKUP_PUSHDOWN is specified
ERR: 1105 runtime error: invalid memory address or nil pointer dereference
RS:Error|1105|runtime error: invalid memory address or nil pointer dereference
OK
RS:IndexLookUp|root||;└─TableRowIDScan(Probe)|cop[tikv]|table:t|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|cop[tikv]|table:t, index:inv(d, b)|range:[1,1], keep order:false, stats:pseudo
OK
OK
ERR: 1105 TiDB doesn't support index 'ib' in the isolation read engines(value: 'tiflash')
ERR: 1815 Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tikv'. Please check tiflash replica.
RS:Error|1815|Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tikv'. Please check tiflash replica.;Warning|1105|TiDB doesn't support index 'ib' in the isolation read engines(value: 'tiflash')
ERR: 1815 Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tikv'. Please check tiflash replica.
OK
OK
ERR: 1176 Key 'nosuch' doesn't exist in table 't'
ERR: 1176 Key 'i' doesn't exist in table 't'
ERR: 1235 function GROUP BY expr ASC|DESC has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
ERR: 1235 function GROUP BY expr ASC|DESC has only noop implementation in tidb now, use tidb_enable_noop_functions to enable these functions
