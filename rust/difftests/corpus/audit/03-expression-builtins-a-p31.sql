@select date_add('2024-01-31x',interval 1 day)
@select date_add('2024-01-31 x',interval 1 day)
@select date_add('2024-01-31 10:00:00x',interval 1 day)
@select timestamp('2024-01-31x')
@select cast('2024-01-31x' as date)
@select cast('2024-01-31x' as datetime)
@select date('2024-01-3x')
@select date_add('2024-01-31x',interval 1 hour)
@select '2024-01-31x' + interval 1 month
@select dayofmonth('2024-01-31x'),last_day('2024-01-31x'),to_days('2024-1-31x')
create table z(id int primary key,s varchar(30),d date)
insert into z values(1,'2024-01-31x','2024-01-31')
@select date_add(s,interval 1 day) from z
@select d=s from z
@select id from z where d='2024-01-31x'
@select id from z where d in ('2024-01-31x')
-- expect-diff: open audit finding
delete from z where d='2024-01-31x'
update z set d='2024-01-31x'
