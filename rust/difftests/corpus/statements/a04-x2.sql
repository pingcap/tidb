create table tj(id int primary key, j json, s set('a','b'), e enum('a','b'), f double, b bit(8), d decimal(10,2), c varchar(20), key(f), key(d))
insert into tj values(1,'1','a','a',0,1,1,'1')
explain format='brief' select id from tj where j=cast('1' as json)
explain format='brief' select id from tj where json_contains(j,cast('1' as json))
explain format='brief' select id from tj where f = -0e0
explain format='brief' select id from tj where f+1 = -0e0
explain format='brief' select id from tj where s=(select s from tj)
explain format='brief' select id from tj where j=(select j from tj)
select id from tj where j=(select j from tj)
select id from tj where s=(select s from tj)
explain format='brief' select id from tj order by f+-0e0 limit 1
prepare p from 'select id from tj where f+1>?'
set @a=1e0
set @b=-0e0
execute p using @a
execute p using @a
execute p using @b
select @@last_plan_from_cache
execute p using @b
select @@last_plan_from_cache
execute p using @a
select @@last_plan_from_cache
-- 14
select last_insert_id(5)
select last_insert_id()
prepare q from 'select id,last_insert_id() from tj where id=last_insert_id()-4'
execute q
execute q
select @@last_plan_from_cache
insert into tj(id) values(last_insert_id(9))
select last_insert_id(), last_insert_id()+1, last_insert_id(3), last_insert_id()
select last_insert_id(3), last_insert_id()
select last_insert_id(), last_insert_id(3)
explain format='brief' select last_insert_id(), tidb_current_tso(), last_insert_id(7), last_insert_id()
select last_insert_id()
begin
explain format='brief' select id from tj where id=tidb_current_tso()
select id from tj
explain format='brief' select id from tj where id=1 and tidb_current_tso()>0
select tidb_current_tso()>0, tidb_current_tso()=@@tidb_current_ts
prepare q2 from 'select tidb_current_tso()=@@tidb_current_ts'
execute q2
commit
begin
execute q2
select tidb_current_tso()=@@tidb_current_ts
commit
select tidb_current_tso()
select tidb_current_tso() from tj
execute q2
create table ai(id int auto_increment primary key, v int)
insert into ai(v) values(1),(last_insert_id())
insert into ai(v) values(last_insert_id()),(last_insert_id())
select * from ai
insert into ai(v) select last_insert_id() from ai
select * from ai
update ai set v=last_insert_id(id+1)
select last_insert_id()
update ai set v=last_insert_id() where last_insert_id(77)=77
select v from ai limit 1
select last_insert_id()
create view vv as select last_insert_id() x, tidb_current_tso()>0 y
select last_insert_id(12)
select * from vv
select last_insert_id(13)
select * from vv
create table gv(a int as (last_insert_id()))
create table gd(a int default (last_insert_id()))
set @x=last_insert_id()
select @x
set @y=(select last_insert_id(44)+last_insert_id())
select @y
select last_insert_id()
select last_insert_id(20) from ai where last_insert_id()=44
select last_insert_id()
do last_insert_id(50)
select last_insert_id()
prepare q5 from 'select last_insert_id()+?'
execute q5 using @a
select last_insert_id(51)
execute q5 using @a
