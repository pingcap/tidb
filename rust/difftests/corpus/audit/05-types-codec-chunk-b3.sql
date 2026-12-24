set sql_mode=''
create table z(id int primary key,d date,dt datetime,ts timestamp)
insert into z values(1,'0000-00-00','0000-00-00','0000-00-00'),(2,'2020-10-10','2020-10-10 1:2:3','2020-10-10 1:2:3')
select id,cast(d as datetime(2)),cast(dt as datetime(3)),cast(ts as datetime(6)) from z
select id,concat(cast(d as datetime(2))),length(cast(dt as datetime(3))) from z
select cast('0000-00-00' as datetime(3)),cast(0 as datetime(3)),cast(0.0 as datetime(2))
select d from z union select cast('2020-01-01 1:1:1.25' as datetime(2))
select coalesce(d,dt),if(id=1,d,cast(dt as datetime(3))),ifnull(d,cast(dt as datetime(3))) from z
select case when id=1 then d else cast(dt as datetime(3)) end from z
create table z2(a datetime(3))
insert into z2 select d from z
insert into z2 select dt from z
insert into z2 values('0000-00-00'),(0)
select * from z2
select min(a),max(a) from z2
alter table z modify dt datetime(3)
select * from z
alter table z modify d datetime(3)
select * from z
select greatest(d,dt),least(d,dt) from z
create table bb(id int primary key,a bit(3),b bit(20),c bit(64))
insert into bb values(1,1,1,1),(2,5,1000,x'ffffffffffffffff'),(3,null,null,null)
-- expect-diff: open audit finding
select if(id>1,a,b),if(id>1,b,a),if(id>1,a,c),coalesce(a,b),coalesce(b,a),ifnull(a,c),case when id>1 then a else b end from bb
select hex(if(id>1,c,a)) from bb
select hex(coalesce(a,c)) from bb
select a from bb union select b from bb
select hex(ifnull(c,a)),hex(ifnull(a,c)) from bb
select hex(greatest(a,b)),least(a,c) from bb
