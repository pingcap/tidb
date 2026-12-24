-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
OK
OK
OK
RS:  └─TableRowIDScan(Probe)|2.00|cop[tikv]|table:nh|keep order:false, stats:pseudo;  ├─Limit(Build)|2.00|cop[tikv]||offset:0, count:2;Projection|2.00|root||test.nh.a, test.nh.b;│ └─IndexFullScan|2.00|cop[tikv]|table:nh, index:a(a)|keep order:true, stats:pseudo;└─IndexLookUp|2.00|root||limit embedded(offset:0, count:2)
RS:0;1;2
RS:1;<nil>
RS:IndexReader|10000.00|root||index:IndexFullScan;└─IndexFullScan|10000.00|cop[tikv]|table:nh, index:a(a)|keep order:true, stats:pseudo
RS:IndexReader|10000.00|root||index:IndexFullScan;└─IndexFullScan|10000.00|cop[tikv]|table:nh, index:a(a)|keep order:true, stats:pseudo
RS:IndexReader|10000.00|root||index:IndexFullScan;└─IndexFullScan|10000.00|cop[tikv]|table:nh, index:a(a)|keep order:true, desc, stats:pseudo
RS:fix_control|45132|1000|1000;fix_control|52869|ON|ON;variable|tidb_opt_index_lookup_cost_factor|1|1;variable|tidb_opt_index_scan_cost_factor|1|1;variable|tidb_opt_prefer_range_scan|ON|ON;variable|tidb_opt_table_rowid_scan_cost_factor|1|1
RS:IndexLookUp|9.99|root||;└─Selection(Probe)|9.99|cop[tikv]||not(isnull(test.pi.b));└─TableRowIDScan|10.00|cop[tikv]|table:pi|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|10.00|cop[tikv]|table:pi, index:pa(a)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|9.99|root||;└─Selection(Probe)|9.99|cop[tikv]||not(isnull(test.pi.b));└─TableRowIDScan|10.00|cop[tikv]|table:pi|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|10.00|cop[tikv]|table:pi, index:pa(a)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|3.33|root||;└─Selection(Probe)|3.33|cop[tikv]||gt(test.pi.b, 1);└─TableRowIDScan|10.00|cop[tikv]|table:pi|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|10.00|cop[tikv]|table:pi, index:pa(a)|range:[1,1], keep order:false, stats:pseudo
RS:IndexLookUp|1.00|root||;└─Selection(Probe)|1.00|cop[tikv]||eq(test.pj.b, 1);└─TableRowIDScan|10.00|cop[tikv]|table:pj|keep order:false, stats:pseudo;├─IndexRangeScan(Build)|10.00|cop[tikv]|table:pj, index:pa(a)|range:[1,1], keep order:false, stats:pseudo
OK
OK
RS:          │     └─TableFullScan|10000.00|mpp[tiflash]|table:r1|keep order:false, stats:pseudo;          │   └─Selection|9990.00|mpp[tiflash]||not(isnull(test.r1.a));          │ └─ExchangeSender|9990.00|mpp[tiflash]||ExchangeType: Broadcast, Compression: FAST;          └─Selection(Probe)|9990.00|mpp[tiflash]||not(isnull(test.r2.a));          ├─ExchangeReceiver(Build)|9990.00|mpp[tiflash]||;        └─HashJoin|12487.50|mpp[tiflash]||inner join, equal:[eq(test.r1.a, test.r2.a)], runtime filter:0[IN] <- test.r1.a;      └─Projection|12487.50|mpp[tiflash]||test.r1.a;    └─HashAgg|1.00|mpp[tiflash]||funcs:count(1)->Column#10;  └─ExchangeSender|1.00|mpp[tiflash]||ExchangeType: PassThrough;HashAgg|1.00|root||funcs:count(Column#10)->Column#9;└─TableFullScan|10000.00|mpp[tiflash]|table:r2|keep order:false, stats:pseudo, runtime filter:0[IN] -> test.r2.a;└─TableReader|1.00|root||MppVersion: 3, data:ExchangeSender
OK
RS:  └─Selection|1.00|mpp[tiflash]||eq(test.r1.b, 2);TableReader|1.00|root||MppVersion: 3, data:ExchangeSender;└─ExchangeSender|1.00|mpp[tiflash]||ExchangeType: PassThrough;└─TableFullScan|10.00|mpp[tiflash]|table:r1|pushed down filter:eq(test.r1.a, 1), keep order:false, stats:pseudo
RS:
