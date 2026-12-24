create table b(d date,t time)
insert into b values('2020-01-31','10:00:00')
select date_add(d,interval '1:1:1' second_microsecond) from b
select date_add(d,interval 9223372036854775807 week) from b
select date_add(t,interval 999999999999 microsecond) from b
