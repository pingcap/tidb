set sql_mode=''
create table dm(a datetime(2), b int, unique key(a))
create table dn(a datetime(2), b int, key(a))
create table d0(a datetime, b int, unique key(a))
create table dd(a date, b int, unique key(a))
create table tt(a time(1), b int, unique key(a))
create table tn(a time(1), b int)
insert into dm values('0000-00-00',1),('2020-01-01',2)
insert into dn values('0000-00-00',1),('2020-01-01',2)
insert into d0 values('0000-00-00',1),('2020-01-01',2)
insert into dd values('0000-00-00',1),('2020-01-01',2)
insert into tt values('00:20:20',1),('01:00:00',2)
insert into tn values('00:20:20',1),('01:00:00',2)
set sql_mode=default
-- expect-diff: open audit finding
select b from dm where a = 0
select b from dm ignore index(a) where a = 0
-- expect-diff: open audit finding
select b from dm where a in (0, '2020-01-01')
-- expect-diff: open audit finding
select b from dm where a >= 0 and a <= 0
select b from dn where a = 0
select b from dn where a in (0,1)
-- expect-diff: open audit finding
select b from d0 where a = 0
-- expect-diff: open audit finding
select b from dd where a = 0
explain format='brief' select b from dm where a = 0
explain format='brief' select b from dn where a = 0
-- expect-diff: open audit finding
select b from dm where a = 0.0
select b from dm where a = 20200101
select b from dm where a = 20200101000000
select b from dm where a = 20200101000000.00
set sql_mode=''
select b from dm where a = 0
select b from dn where a = 0
set sql_mode=default
update tt set b=b+1 where a = '2020-01-01'
update tn set b=b+1 where a = '2020-01-01'
delete from tt where a = '2020-01-01'
select b from tt where a = '2020-01-01'
show warnings
select b from tn where a = '2020-01-01'
show warnings
explain format='brief' update tt set b=b+1 where a = '2020-01-01'
update tt set b=b+1 where a in ('2020-01-01','01:00:00')
update tt set b=b+1 where a = 'abc'
update tt set b=b+1 where a = '01:99:00'
update tt set b=b+1 where a = '999:00:00'
insert into tn select b, b from tt where a = '2020-01-01'
update tt set b=b+1 where a > '2020-01-01'
select b from tt order by b
