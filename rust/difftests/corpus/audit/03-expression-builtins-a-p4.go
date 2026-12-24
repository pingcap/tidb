-- gorun 2d5f0e4a879e
OK
OK
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
ERR: 1292 Truncated incorrect DOUBLE value: '0x'
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:1|1;2|2;3|3
ERR: 1292 Truncated incorrect DOUBLE value: '0x'
RS:1;2;3
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:1;2;3
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:1;2;3
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:1;2;3
ERR: 1292 Truncated incorrect DOUBLE value: '5x'
RS:3
RS:  └─Selection|1.00|root||test.e1.s;Delete|N/A|root||N/A;└─Point_Get|1.00|root|table:e1|handle:1;└─Projection|1.00|root||test.e1.id, test.e1.u
ERR: 1365 Division by 0
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(v),avg(v) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select bit_or(v),bit_and(v),bit_xor(v) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select std(v),variance(v) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(s),max(v+0) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select v+0,v+1,v*2,-v,v=12,v>5,v in (12) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(distinct v) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sum(v) over(order by id) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(dt,interval x'35' day),date_add(da,interval x'3130' month),date_sub('2024-01-31',interval 0x3130 day) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(dt,interval b'00110101' day) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dt + interval x'35' day from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select timestampadd(day,x'35',da) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select adddate(da,x'35'),subdate(da,x'35') from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_instr(s,'x',9) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_instr(v,'x',9) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_substr(s,'x',9) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select regexp_replace(s,'x','y',9) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select time(9223372036854775808),time(-9223372036854775807-1),timediff(18446744073709551615,0)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast(v as time) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hour(v),time_to_sec(v) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select mask_full(en),1 from e1"
RS:1
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_valid(en) from e1"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select json_valid(cast(s as char)),json_valid(v) from e1"
