create table g(id int primary key, b8 bit(8), b64 bit(64), u bigint unsigned, f float, r varchar(100), ri bigint, ru bigint unsigned)
insert into g values(1,b'1',x'ffffffffffffffff',7,1.1,null,null,null),(2,b'10000001',b'1',8,2.55,null,null,null)
select id,~b8,~b64,-b8,-b64,ceil(b64),floor(b8) from g where id=2
select id,ceil(b64),floor(b64),~b64 from g
select -b64 from g where id=1
-- expect-diff: open audit finding
update g set ru=~b8
-- expect-diff: open audit finding
select id,ru from g
update g set r=~b64
select id,r from g
update g set r=-b8
select id,r from g
update g set r=-b64 where id=1
select id,r from g
update g set r=ceil(b64)
select id,r from g
update g set ri=floor(b64) where id=1
select id,ri from g
update g set ri=ceil(b64) where id=1
select id,ri from g
delete from g where ceil(b64)<0 and id=(select 1)
select id from g
insert into g(id,u,ru) values(5,7,truncate(cast(7 as unsigned),null))
-- expect-diff: open audit finding
select id,ru from g
update g set ru=truncate(u,null)
-- expect-diff: open audit finding
select id,u,ru from g
-- expect-diff: open audit finding
select truncate(cast(7 as unsigned),null),truncate(7,null),truncate(u,null) from g
create table gc(b bit(8), x bigint unsigned as (~b) stored, y bigint as (ceil(b)) stored)
insert into gc(b) values(3)
select x,y from gc
update g set r=round(f,1)
update g set r=truncate(f,1)
select id,r from g
update g set f=truncate(f,1)
select id,f from g
select exp(1000)
update g set r=exp(1000)
-- expect-diff: open audit finding
update g set r=exp(u*1000)
