create table o(id int primary key, c int, d int)
create table t1(id int primary key, a int, b int, key(a))
create table t2(id int primary key, a int, b int, key(a))
insert into o values (1,3,1),(2,5,2),(3,9,3),(4,null,4),(5,0,5)
insert into t1 values (1,1,1),(2,1,2),(3,2,3),(4,3,4),(5,4,0)
insert into t2 values (1,1,1),(2,2,2),(3,2,3),(4,3,4),(5,5,5)
update o set d=(select /*+ inl_join(t2) */ count(*) from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c)
select * from o
delete from o where not exists (select /*+ inl_join(t2) no_decorrelate() */ 1 from t1 join t2 on t1.a=t2.a and t1.b+t2.b>o.c)
select * from o
create table sg(id int primary key,a int, b int)
insert into sg values(1,1,1),(2,1,2)
select 1
select 1
