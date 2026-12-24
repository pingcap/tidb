set sql_mode=''
create table b(id int primary key,d date,dt datetime(2),t time,s varchar(30))
insert into b values(1,'2020-01-31','2020-01-31 10:00:00.5','10:00:00','2020-01-31')
select date_add(d,interval '1:1:1' second_microsecond),date_add(d,interval '1:1:1:1' hour_second),date_add(d,interval '1 1:1:1.5' day_second),date_add(t,interval '1 1:1:1:5' day_second) from b
show warnings
select date_add(d,interval '99999999999999999999' minute_second) from b
show warnings
select date_add(d,interval '9223372036854775807' hour_second) from b
select date_add('2020-01-01',interval '99999999999999999999' hour_second)
select date_add('2020-01-01',interval 9223372036854775807 hour_second)
select date_add(d,interval 9223372036854775807 week),date_add(d,interval 9223372036854775807 quarter) from b
select date_add('2020-01-01',interval 9223372036854775807 week)
show warnings
select date_add('2020-01-01',interval 9223372036854775807 quarter)
select date_add(t,interval 999999999999 microsecond),date_add(t,interval 3020400 second),date_add(t,interval 2.5e0 minute),date_add(t,interval 2.5e0 hour),date_add(t,interval 2 hour) from b
show warnings
select date_add(time'10:00:00',interval 2.5e0 minute),date_add(time'10:00:00',interval 2.5 minute),date_add(time'10:00:00',interval '2.5' minute)
show warnings
select date_add('2020-01-31',interval '1:1:1' year_month),date_add(20200131,interval 0 year_month)
select date_add('2020-01-31 10:00:00.5',interval 1 day),date_add('2020-01-31 10:00:00.5',interval 1 month)
select concat(date_add(s,interval 1 day)),concat(date_add('2020-01-31 10:00:00.5',interval 1 day)) from b
select date_add(d,interval b'1' day),date_add(d,interval x'31' day),date_add('2020-01-31',interval b'1' day),date_add('2020-01-31',interval x'31' day),b'1'+0 from b
