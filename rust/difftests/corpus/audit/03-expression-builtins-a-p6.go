-- gorun 2d5f0e4a879e
OK
OK
RS:Projection|10000.00|root||and(ge(test.e1.j, cast(test.e1.s, json BINARY)), le(test.e1.j, test.e1.j))->Column#10, not(and(ge(test.e1.j, test.e1.j), le(test.e1.j, cast(test.e1.s, json BINARY))))->Column#11, and(ge(cast(test.e1.s, json BINARY), test.e1.j), le(test.e1.s, test.e1.s))->Column#12;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
RS:Projection|10000.00|root||and(ge(test.e1.j, cast(test.e1.s, json BINARY)), le(test.e1.j, test.e1.j))->Column#10, le(test.e1.j, test.e1.j)->Column#11, eq(test.e1.j, test.e1.j)->Column#12;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select j>=s and j<=j,j<=j,j=j,j>=s,j between s and j from e1"
RS:Projection|10000.00|root||date_add(test.e1.dt, 0x35, DAY)->Column#10, 2024-01-06->Column#11;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
RS:Projection|10000.00|root||date_add(test.e1.dt, 0x05, DAY)->Column#10, timestampadd(DAY, 53, test.e1.dt)->Column#11;└─TableFullScan|10000.00|cop[tikv]|table:e1|keep order:false, stats:pseudo;└─TableReader|10000.00|root||data:TableFullScan
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(dt,interval b'101' second),dt+interval x'35' minute_second from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(dt,interval cast(x'35' as binary) day),date_add(dt,interval concat(x'35') day),date_add(dt,interval '5' day) from e1"
RS:1|"x"|abc|abc|2024-01-31 10:00:00|2024-01-31|5|10:00:00;2|"abc"|x|x|2024-01-31 10:00:00|2024-01-31|5|10:00:00
