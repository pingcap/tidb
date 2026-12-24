-- gorun 2d5f0e4a879e
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select str_to_date('Mar 5 2024','%b %d %Y'),str_to_date('Mar','%b'),str_to_date('2024-03-05','%Y-%m-%d'),str_to_date('2024 March 5','%Y %M %d'),str_to_date('2024-01-05 03','%Y-%m-%d %h')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select str_to_date('2024-01-01 12:30:00','%Y-%m-%d %h:%i:%s'),str_to_date('2024-01-01 12:30','%Y-%m-%d %I:%i'),str_to_date('01/02/2024 12:15:00 AM','%m/%d/%Y %h:%i:%s %p'),str_to_date('01/02/2024 12:15:00 PM','%m/%d/%Y %h:%i:%s %p'),str_to_date('01/02/2024 11:15:00 PM','%m/%d/%Y %r')"
OK
RS:2024-02-01 10:11:12.345000
OK
RS:2024-02-01 10:11:12.345000
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('2024-01-31 10:11:12.345',interval 1 day),date_add('2024-01-31 10:11:12.5',interval 1 second),date_sub('2024-01-31 10:11:12.10',interval 1 month)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(tm,interval 1.5e0 minute),date_add(tm,interval 1.5e0 hour),date_add(dt,interval 2.5e0 day),date_add('2024-01-01',interval 2.5e0 month) from q"
ERR: 1292 Truncated incorrect 1.5 value: '%!s(MISSING)'
ERR: 1292 Incorrect datetime value: '0000-00-00 00:00:00'
ERR: 1292 Incorrect datetime value: '0000-00-00 00:00:00'
ERR: 1292 Incorrect datetime value: '0000-00-00 00:00:00' for column 'dt' at row 1
ERR: 1292 Truncated incorrect time value: '9223372036854775808'
OK
RS:1|2024-02-01|2024-01-31 10:11:12|10:00:00
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select convert_tz('9999-12-31 23:59:59','UTC','+08:00')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(20240131,interval 1 day),date_add(20240131101112,interval 1 second),date_add(20240131.5,interval 1 day),date_add(20240131101112.345,interval 1 second),date_add(b'101',interval 1 day),date_add(240131,interval 1 day),date_add(101,interval 1 day)"
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(bt,interval 1 day) from b"
OK
OK
OK
RS:1|2000-10-24;2|2000-01-02
