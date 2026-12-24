-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
ERR: 1062 Duplicate entry '5' for key 't.ub'
OK
ERR: 1176 Key 'ub' doesn't exist in table 't'
OK
OK
OK
ERR: 8200 Unsupported add partial index: add partial index without fast reorg is not supported
OK
OK
OK
OK
OK
RS:2|2|7;3|3|7;4|4|4;5|5|9
RS:TableReader|3330.00|root||data:Selection;└─Selection|3330.00|cop[tikv]||gt(test.e.d, 0), not(isnull(test.e.f));└─TableFullScan|10000.00|cop[tikv]|table:e|keep order:false, stats:pseudo
RS:TableReader|9.99|root||data:Selection;└─Selection|9.99|cop[tikv]||eq(test.e.d, 3), not(isnull(test.e.f));└─TableFullScan|10000.00|cop[tikv]|table:e|keep order:false, stats:pseudo
OK
OK
OK
OK
ERR: 8200 Unsupported add partial index: add partial index without fast reorg is not supported
OK
OK
RS:add index /* subjob */|public|5|done;add index|none|0|cancelled;add index|public|5|synced;alter table multi-schema change|none|0|synced;create table|public|0|synced
