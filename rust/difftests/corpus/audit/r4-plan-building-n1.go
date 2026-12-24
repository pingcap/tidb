-- gorun 2d5f0e4a879e
OK
OK
RS:Limit|5.00|root||offset:0, count:5;└─MemTableScan|10000.00|root|table:COLUMNS|column_name:["a","b"];└─Selection|5.00|root||in(Column#4, "a", "b")
RS:Selection|8000.00|root||or(eq(Column#2, "X"), eq(Column#3, "t"));└─MemTableScan|10000.00|root|table:STATISTICS|
RS:1|1|1;1|2|1;2|3|2;2|4|2;3|5|3
RS:2|1|1;2|1|1
RS:1|2
RS:2;3
RS:1|2;2|1;3|1
RS:1;2;3
RS:2;3;5
