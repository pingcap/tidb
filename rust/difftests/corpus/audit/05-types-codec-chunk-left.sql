create table d(id int primary key,d date,t time,dt datetime,s varchar(80),v int,y int)
insert into d values(1,'2020-01-31','10:00:00','2020-01-31 01:02:03','x',1,1)
-- expect-diff: open audit finding
select v,any_value(y) is null from d group by v
-- expect-diff: open audit finding
select v,any_value(y)+1 from d group by v
select v,any_value(y) from d group by v
-- expect-diff: open audit finding
select v,abs(any_value(y)) from d group by v
select any_value(y)+1 from d
select v,any_value(y+1) from d group by v
select date_add(d,interval '99999999999999999999' minute_second) from d
show warnings
select date_add(t,interval 3020400 second) from d
show warnings
select date_add(d,interval 18446744073709551615 minute_second) from d
select date_add(d,interval '99999999999999999999' hour_minute) from d
select cast('24' as datetime)
show warnings
select cast(0.5 as datetime)
show warnings
select cast('20201010+0800' as datetime)
-- expect-diff: open audit finding
show warnings
select cast('20201010.1234567' as datetime)
-- expect-diff: open audit finding
show warnings
select timestamp('2020-02-30')
show warnings
select convert_tz('0000-00-00','+00:00','+08:00')
show warnings
select cast(99999999999 as time)
-- expect-diff: open audit finding
show warnings
select cast(8390000 as time)
-- expect-diff: open audit finding
show warnings
select timestamp('2020-10-10 10:11:12..5')
select timestamp('2020.10.10')
-- expect-diff: open audit finding
select convert_tz('9999-12-31 23:59:59.999999','+00:00','+08:00')
select timestamp('2020-10-10T10:11:12z')
select timestamp('2020-10-10a')
select cast('-1.5e-3' as unsigned)
-- expect-diff: open audit finding
show warnings
select cast('--5' as unsigned)
-- expect-diff: open audit finding
show warnings
select cast('--5' as decimal)
-- expect-diff: open audit finding
show warnings
create table u(f float,s float,j json,ts timestamp null)
-- expect-diff: open audit finding
insert into u(f) select 1e300
insert into u(f) values(1e300)
insert into u(s) values('1e-99999999999999999999')
select * from u
insert ignore into u(ts) select 1.5e0
insert ignore into u(ts) select 4294967295 from d
select * from u
create table vt(id int primary key,v vector,i int)
insert into vt values(1,'[1,2]',1)
-- expect-diff: open audit finding
select unix_timestamp(v) from vt
-- expect-diff: open audit finding
select count(*) from vt a join vt b on a.v=b.v
-- expect-diff: open audit finding
select count(*) from vt a join vt b on a.i=b.v
select id from vt where v in (1,2)
-- expect-diff: open audit finding
select hex(v) from vt
-- expect-diff: open audit finding
show warnings
