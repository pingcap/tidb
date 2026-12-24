create table s(id int primary key,v varchar(40),f double,g bit(8),i int,u int unsigned)
insert into s values(1,'18446744073709551615',1.5,b'101',7,4294967295),(2,'10:11:12',20200101,b'1',8,1)
select id,cast(v as time) from s
create table w(id int primary key,t time,d date,dt datetime,ts timestamp null,j json,vc vector(2),i int)
insert ignore into w(id,t) select id,v from s
select id,t from w
-- expect-diff: open audit finding
insert into w(id,t) select id+10,v from s where id=1
select time_to_sec(v) from s where id=1
select cast(cast('18446744073709551615' as json) as time)
insert ignore into w(id,d) select id+20,f from s
insert ignore into w(id,dt) select id+30,g from s
insert ignore into w(id,ts) select id+40,u from s
insert ignore into w(id,vc) select id+50,i from s
insert ignore into w(id,j) select id+60,v from s
select id,d,dt,ts,j,vc from w where id>20
insert into w(id,j) values(100,'1')
insert ignore into w(id,j) values(100,'2') on duplicate key update j='x'
show warnings
select id,j from w where id=100
insert ignore into w(id,d) values(100,null) on duplicate key update d='x'
show warnings
insert ignore into w(id,i) values(100,1) on duplicate key update i='x'
show warnings
-- expect-diff: open audit finding
insert into w(id,d) values(200,x'01')
-- expect-diff: open audit finding
insert into w(id,d) values(201,1e0)
