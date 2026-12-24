-- gorun 2d5f0e4a879e
OK
OK
OK
OK
OK
OK
OK
RS:2|1;5|3
RS:2|1;5|3
RS:2|1
OK
RS:2|1;3|2;5|3
RS:2|1;3|2;5|3
RS:2|1;3|2;5|3
RS:TableReader|20.00|root||data:Selection;└─Selection|20.00|cop[tikv]||in(test.h.b, 1, 3);└─TableFullScan|10000.00|cop[tikv]|table:h|keep order:false, stats:pseudo
OK
RS:TableReader|20.00|root||data:Selection;└─Selection|20.00|cop[tikv]||in(test.h.b, 3, 1);└─TableFullScan|10000.00|cop[tikv]|table:h|keep order:false, stats:pseudo
RS:TableReader|20.00|root||data:Selection;└─Selection|20.00|cop[tikv]||in(test.h.b, 1, 3);└─TableFullScan|10000.00|cop[tikv]|table:h|keep order:false, stats:pseudo
OK
RS:2|1;5|3
OK
RS:2|1;5|3
OK
RS:2|1;5|3
