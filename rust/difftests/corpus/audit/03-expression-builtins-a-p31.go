-- gorun 2d5f0e4a879e
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('2024-01-31x',interval 1 day)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('2024-01-31 x',interval 1 day)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('2024-01-31 10:00:00x',interval 1 day)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select timestamp('2024-01-31x')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('2024-01-31x' as date)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select cast('2024-01-31x' as datetime)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date('2024-01-3x')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add('2024-01-31x',interval 1 hour)"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select '2024-01-31x' + interval 1 month"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select dayofmonth('2024-01-31x'),last_day('2024-01-31x'),to_days('2024-1-31x')"
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select date_add(s,interval 1 day) from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select d=s from z"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from z where d='2024-01-31x'"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select id from z where d in ('2024-01-31x')"
ERR: 8034 Incorrect datetime value: '2024-01-31x'
ERR: 1292 Incorrect date value: '2024-01-31x'
