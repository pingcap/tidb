create table t(id int primary key auto_increment, a int, key(a))
create table p(id int, a int) partition by hash(id) partitions 4
insert into p values (1,1),(2,2),(3,3),(4,4)
insert into t(a) values (1),(2),(3)
-- expect-diff: open audit finding
explain format='brief' select * from p where id=last_insert_id()
select * from p where id=last_insert_id()
insert into t(a) select a from p where id=last_insert_id()
select id,a from t
insert into t(a) values (last_insert_id()+100),(last_insert_id()+200)
select id,a from t
select last_insert_id()
update t set a=last_insert_id(id+50) where id=2
select last_insert_id()
select id,last_insert_id(id),last_insert_id() from t
select last_insert_id()
select last_insert_id(3)+last_insert_id()
select * from t where id=last_insert_id(2) and last_insert_id()=2
select last_insert_id(9),(select last_insert_id()) from t limit 1
prepare s from 'select * from t where id=last_insert_id()'
execute s
insert into t(a) values (77)
execute s
select last_insert_id(-1), last_insert_id()
select last_insert_id('5x')
show warnings
select last_insert_id(null), last_insert_id()
select last_insert_id()
select last_insert_id(1.6e0),last_insert_id()
insert into t(a) values (5) on duplicate key update id=last_insert_id(id)
select count(last_insert_id()) from t group by last_insert_id()
