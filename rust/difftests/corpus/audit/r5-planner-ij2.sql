create table o(id int primary key, c int, d int)
create table t1(id int primary key, a int, b int, key(a))
create table t2(id int primary key, a int, b int, key(a))
insert into o values (1,3,1),(2,5,2),(3,9,3),(4,null,4),(5,0,5)
insert into t1 values (1,1,1),(2,1,2),(3,2,3),(4,3,4),(5,4,0)
insert into t2 values (1,1,1),(2,2,2),(3,2,3),(4,3,4),(5,5,5)
insert into t2 select id+5,id+5,id from t2
insert into t2 select id+10,id+10,id from t2
insert into t2 select id+20,id+20,id from t2
insert into t2 select id+40,id+40,id from t2
insert into t2 select id+80,id+80,id from t2
insert into t2 select id+160,id+160,id from t2
insert into t2 select id+320,id+320,id from t2
insert into t2 select id+640,id+640,id from t2
insert into t2 select id+1280,id+1280,id from t2
insert into t2 select id+2560,id+2560,id from t2
insert into t2 select id+5120,id+5120,id from t2
analyze table o,t1,t2 all columns
select o.id,(select count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
explain format='brief' select o.id,(select count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c) x from o order by o.id
select o.id,(select count(*) from t1, t2 where t1.a=t2.id and t1.b+t2.b>o.c) x from o order by o.id
delete from o where not exists (select 1 from t1, t2 where t1.a=t2.id and t1.b+t2.b>o.c)
select * from o
select o.id, x.s from o, lateral (select sum(t1.b) s from t1 where t1.b>o.c) x order by o.id
select o.id, x.s from o, lateral (select count(*) s from t1 where t1.b>o.c) x order by o.id
select o.id, x.s from o left join lateral (select sum(t1.b) s from t1 where t1.b>o.c) x on true order by o.id
explain format='brief' select o.id, x.s from o, lateral (select sum(t1.b) s from t1 where t1.b>o.c) x order by o.id
