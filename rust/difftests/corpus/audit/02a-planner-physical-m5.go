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
RS:    └─Projection_31|3.00|mpp[tiflash]||test.t4.b, test.t4.d;  └─ExchangeSender_39|3.00|mpp[tiflash]||ExchangeType: PassThrough;StreamAgg_13|1.00|root||funcs:count(test.t4.b)->Column#6, funcs:count(test.t4.d)->Column#7;└─TableRangeScan_38|3.00|mpp[tiflash]|table:x|range:[8,+inf], keep order:false, PartitionTableScan:true;└─TableReader_40|3.00|root|partition:p1,p2|MppVersion: 3, data:ExchangeSender_39
RS:
RS:    └─Projection_31|4.00|mpp[tiflash]||test.s4.b, test.s4.d;  └─ExchangeSender_39|4.00|mpp[tiflash]||ExchangeType: PassThrough;StreamAgg_13|1.00|root||funcs:count(test.s4.b)->Column#6, funcs:count(test.s4.d)->Column#7;└─TableRangeScan_38|4.00|mpp[tiflash]|table:x|range:[8,+inf], keep order:false;└─TableReader_40|4.00|root||MppVersion: 3, data:ExchangeSender_39
RS:
RS:  └─StreamAgg_10|1.00|cop[tikv]||funcs:count(test.s4.b)->Column#12, funcs:count(test.s4.d)->Column#13;StreamAgg_27|1.00|root||funcs:count(Column#12)->Column#6, funcs:count(Column#13)->Column#7;└─TableFullScan_25|7.00|cop[tikv]|table:x|keep order:false;└─TableReader_28|1.00|root||data:StreamAgg_10
RS:  └─StreamAgg_10|1.00|cop[tikv]||funcs:count(test.t4.b)->Column#12, funcs:count(test.t4.d)->Column#13;StreamAgg_27|1.00|root||funcs:count(Column#12)->Column#6, funcs:count(Column#13)->Column#7;└─TableFullScan_25|7.00|cop[tikv]|table:x|keep order:false;└─TableReader_28|1.00|root|partition:all|data:StreamAgg_10
RS:  └─StreamAgg_11|1.00|cop[tikv]||funcs:count(1)->Column#9;StreamAgg_28|1.00|root||funcs:count(Column#9)->Column#6;└─TableRangeScan_26|4.00|cop[tikv]|table:x|range:[8,+inf], keep order:false;└─TableReader_29|1.00|root||data:StreamAgg_11
RS:          └─ExchangeSender_27|7.00|mpp[tiflash]||ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.s4.b, collate: binary];        └─ExchangeReceiver_28|7.00|mpp[tiflash]||;      └─HashAgg_47|7.00|mpp[tiflash]||group by:test.s4.b, funcs:count(1)->Column#6, funcs:firstrow(test.s4.b)->test.s4.b;    └─Projection_49|7.00|mpp[tiflash]||Column#6, test.s4.b;  └─Projection_5|7.00|mpp[tiflash]||test.s4.b, Column#6;TableReader_55|7.00|root||MppVersion: 3, data:ExchangeSender_54;└─ExchangeSender_54|7.00|mpp[tiflash]||ExchangeType: PassThrough;└─TableFullScan_26|7.00|mpp[tiflash]|table:x|keep order:false
RS:          └─ExchangeSender_27|7.00|mpp[tiflash]||ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.t4.b, collate: binary];        └─ExchangeReceiver_28|7.00|mpp[tiflash]||;      └─HashAgg_47|7.00|mpp[tiflash]||group by:test.t4.b, funcs:count(1)->Column#6, funcs:firstrow(test.t4.b)->test.t4.b;    └─Projection_49|7.00|mpp[tiflash]||Column#6, test.t4.b;  └─Projection_5|7.00|mpp[tiflash]||test.t4.b, Column#6;TableReader_55|7.00|root|partition:all|MppVersion: 3, data:ExchangeSender_54;└─ExchangeSender_54|7.00|mpp[tiflash]||ExchangeType: PassThrough;└─TableFullScan_26|7.00|mpp[tiflash]|table:x|keep order:false, PartitionTableScan:true
RS:    └─Projection_31|4.00|621724.66|mpp[tiflash]||test.s4.b, test.s4.d;  └─ExchangeSender_39|4.00|621724.66|mpp[tiflash]||ExchangeType: PassThrough;StreamAgg_13|1.00|399.20|root||funcs:count(test.s4.b)->Column#6, funcs:count(test.s4.d)->Column#7;└─TableRangeScan_38|4.00|621724.62|mpp[tiflash]|table:x|range:[8,+inf], keep order:false;└─TableReader_40|4.00|0.00|root||MppVersion: 3, data:ExchangeSender_39
RS:    └─Projection_30|4.00|mpp[tiflash]||test.s4.b, test.s4.d;  └─ExchangeSender_36|4.00|mpp[tiflash]||ExchangeType: PassThrough;StreamAgg_13|1.00|root||funcs:count(test.s4.b)->Column#6, funcs:count(test.s4.d)->Column#7;└─TableRangeScan_35|4.00|mpp[tiflash]|table:x|range:[8,+inf], keep order:false;└─TableReader_37|4.00|root||MppVersion: 3, data:ExchangeSender_36
RS:    └─Projection_30|4.00|621724.66|mpp[tiflash]||test.s4.b, test.s4.d;  └─ExchangeSender_36|4.00|621724.66|mpp[tiflash]||ExchangeType: PassThrough;StreamAgg_13|1.00|399.20|root||funcs:count(test.s4.b)->Column#6, funcs:count(test.s4.d)->Column#7;└─TableRangeScan_35|4.00|621724.62|mpp[tiflash]|table:x|range:[8,+inf], keep order:false;└─TableReader_37|4.00|0.00|root||MppVersion: 3, data:ExchangeSender_36
RS:  └─Projection_19|4.00|950.39|cop[tikv]||test.s4.b, test.s4.d;StreamAgg_11|1.00|481.57|root||funcs:count(test.s4.b)->Column#6, funcs:count(test.s4.d)->Column#7;└─TableRangeScan_22|4.00|949.59|cop[tikv]|table:x|range:[8,+inf], keep order:false;└─TableReader_23|4.00|82.37|root||data:Projection_19
