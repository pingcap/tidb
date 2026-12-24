create table dt(id int primary key, d datetime, s varchar(40), t date)
insert into dt values(1,'2020-01-01','2020-01-01x','2020-01-01')
select date('2020-01-01x')
show warnings
-- expect-diff: open audit finding
select id from dt where d='2020-01-01x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from dt where t='2020-01-01x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from dt where d>='2020-01-01 00:00:00x'
-- expect-diff: open audit finding
show warnings
select date(s) from dt
show warnings
select year(s),month(s),dayofweek(s) from dt
show warnings
-- expect-diff: open audit finding
select id from dt where d=s
-- expect-diff: open audit finding
show warnings
select cast(s as datetime) from dt
show warnings
select date_add('2020-01-01x',interval 1 day)
show warnings
select datediff('2020-01-01x','2019-01-01')
show warnings
select date('2020-01-0x')
show warnings
select date('2020-0x-01')
show warnings
select date('2020-01-01 1x:00:00')
show warnings
select date('x020-01-01')
-- expect-diff: open audit finding
show warnings
select date('2020-01-99999999999999999999')
show warnings
select date('abc')
show warnings
select date('2020-01-01 10:00:00.5x')
show warnings
update dt set d='2020-01-01x'
insert ignore into dt values(2,'2020-01-01x','a','2020-01-01x')
show warnings
select * from dt
-- expect-diff: open audit finding
delete from dt where d='2020-01-01x'
