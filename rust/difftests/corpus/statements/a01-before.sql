create table t(a int, b int)
insert into t values(1,1),(2,2),(3,3)
prepare s1 from 'select sum(a) over (order by a range between ? preceding and current row) from t'
set @a='1', @b=1.5, @c='a', @d=interval(1,2), @n=null, @m=-1
execute s1 using @a
execute s1 using @b
execute s1 using @c
execute s1 using @n
execute s1 using @m
prepare s2 from 'select sum(a) over (order by a range between current row and ? following) from t'
execute s2 using @a
execute s2 using @b
prepare s3 from 'select sum(a) over w from t window w as (order by a range between ? preceding and ? following)'
execute s3 using @a,@b
create table td(d datetime, a int)
insert into td values('2020-01-01',1),('2020-01-02',2),('2020-01-05',3)
prepare s4 from 'select sum(a) over (order by d range between interval ? day preceding and current row) from td'
execute s4 using @a
execute s4 using @b
execute s4 using @n
execute s4 using @m
prepare s5 from 'select sum(a) over (order by d range between ? preceding and current row) from td'
prepare s6 from 'select sum(a) over (order by a range between interval ? day preceding and current row) from td'
prepare s7 from 'select sum(a) over (range between ? preceding and current row) from td'
create view v as select * from t
create sequence sq
split table v by (1)
split table v between (1) and (10) regions 2
split table sq by (1)
split table v index a by (1)
split table v index a between (1) and (10) regions 2
split table sq between (1) and (10) regions 2
split partition table v by (1)
split table v partition(p0) by (1)
show table v regions
show table sq regions
show table v index a regions
show table v partition (p0) regions
create table a(id int primary key, x int)
create table b(id int, b int, key b(b))
insert into a values(1,1),(2,2)
insert into b values(1,1),(2,2)
update a join (select /*+ use_index(zz,b) */ id from b) q on a.id=q.id set a.x=3
update a join (select /*+ hash_join(zz) */ id from b) q on a.id=q.id set a.x=3
update a, (select /*+ use_index(zz,b) */ id from b) q set a.x=4 where a.id=q.id
delete a from a join (select /*+ use_index(zz,b) */ id from b where id>5) q on a.id=q.id
create table oa(x int primary key, y int, z varchar(30))
create table ob(x int, y int, v varchar(10), w varchar(10))
insert into oa values(1,1,'a')
insert into ob values(1,2,'5','6')
insert into oa(x,y) select x,y from ob on duplicate key update z=concat(ob.w,w)
select * from oa
insert into oa(x,y) select x,y from ob on duplicate key update z=w, y=length(ob.w)
insert into oa(x,y) select x,y from ob on duplicate key update z=concat(ob.w,ob.v), y=v
insert into oa(x,y) select x,y from ob on duplicate key update z=concat(zr.ob.w,ob.w,w)
insert into oa(x,y) select x,y from ob on duplicate key update z=concat(W,w)
insert into oa(x,y) select x,y from ob on duplicate key update z=concat(w,ob.w)
insert into oa(x,y) select x+1,y from ob on duplicate key update z=concat(X,ob.x)
insert into oa(x,y) select x+0,w from ob on duplicate key update z=concat(ob.W,Ob.w,w)
insert into oa(x,y) select o1.x,o2.y from ob o1 join ob o2 on 1 on duplicate key update z=concat(o1.w,o2.w)
insert into oa(x,y) select o1.x,o2.y from ob o1 join ob o2 on 1 on duplicate key update z=concat(o1.w,w)
insert into oa(x,y) select o1.x,o2.y from ob o1 join ob o2 on 1 on duplicate key update z=w
insert into oa(x,y) select x as w,y from ob on duplicate key update z=concat(ob.w,w)
select * from oa
create table tm(t time primary key, k int)
insert into tm values('10:00:00',1)
select * from tm where t=4294967295
update tm set k=1 where t=4294967295
select * from tm where t in (4294967295,1)
create table vc(v varchar(10) primary key, u varchar(10), k int, unique key(u))
insert into vc values('abc','abc',1)
select * from vc where v=timestamp'2020-01-01 00:00:00'
select * from vc where u=timestamp'2020-01-01 00:00:00'
create table db(d double primary key, e double)
insert into db values(0,0)
select * from db where d='a' collate utf8mb4_bin
select * from db where e='a' collate utf8mb4_bin
select * from db where e='a'
select e='a' collate utf8mb4_bin from db
do sleep(0),zz
do nosuch
do t.nosuch
do sum(zz)
do (select zz)
do (select 1 from t where zz)
do 1+zz
create index x on t(a) type hypo
explain select /*+ hypo_index(t, x, a) */ a from t where a=1
explain select /*+ hypo_index(t, x, a) use_index(t,x) */ a from t where a=1
explain select /*+ hypo_index(t, xx, a, b) */ a from t where a=1
explain select /*+ hypo_index(t, xx, zz) */ a from t where a=1
explain select /*+ hypo_index(t, xx) */ a from t where a=1
explain select /*+ hypo_index(t, X, A) */ a from t where a=1
explain select /*+ hypo_index(nn, X, A) */ a from t where a=1
explain select /*+ hypo_index(t) */ a from t where a=1
explain select /*+ hypo_index(t@sel_2, x, a) */ a from t where a=1
explain select /*+ hypo_index(q, x, a) */ a from t q where a=1
explain select /*+ hypo_index(zr.t, x, a) */ a from t where a=1
explain analyze select /*+ hypo_index(t, x, a) */ a from t where a=1
select /*+ hypo_index(t, x, a) */ a from t where a=1
explain update /*+ hypo_index(t, x, a) */ t set b=1 where a=1
set transaction isolation level serializable
set tx_isolation_one_shot='SERIALIZABLE'
set session transaction isolation level serializable
set transaction isolation level read uncommitted
set tidb_skip_isolation_level_check=1
set transaction isolation level serializable
set tx_isolation_one_shot='SERIALIZABLE'
set tidb_skip_isolation_level_check=0
create table x1(a int auto_increment key, b int auto_increment key)
create table x1(a int auto_increment key, b int key)
create table x1(a int auto_increment, b int auto_increment)
create table x1(a int auto_increment key, b int auto_increment)
select 1 member of ((1,2))
select (1,2) member of ('[1]')
select (1,2) member of ((1,2))
select `values`(a) from t
select `values`(1)
select VALUES(a) from t
create table r1(a int)
create view vr as select * from r1
prepare p1 from 'select * from vr'
rename table r1 to r2
execute p1
execute p1
create table a4(c year unique key, b int, e smallint)
insert into a4 values(0,1,1),(2020,2,2)
update a4 set e=18446744073709551615 where c in (0,1)
update a4 set e=18446744073709551615 where c in (1,2)
update a4 set e=18446744073709551615 where c in (2001,1)
update a4 set e=18446744073709551615 where c in (0,2020)
select * from a4
create table a5(b int primary key, e smallint)
insert into a5 values(1,1),(2,2)
update a5 set e=18446744073709551615 where b in (1,2.5)
update a5 set e=18446744073709551615 where b=1 and e=1
update a5 set e=18446744073709551615 where b=1 or b=2
update a5 set e=18446744073709551615 where b=1
update a5 set e=18446744073709551615 where b in (1,2)
select * from a5
create table b3(a tinyint unsigned not null primary key, b int not null)
update b3 set a=default where a=18446744073709551615
update b3 set b=default where a=18446744073709551615
explain update b3 set b=default where a=18446744073709551615
explain update b3 set b=1 where a=18446744073709551615
explain delete from b3 where a=18446744073709551615
update b3 set b=default where a=1
create table j1(a int, b int, key(a))
create table j2(a int, b int, key(a))
select /*+ inl_join(j2) no_index_join(j2) */ * from j1 join j2 on j1.a=j2.a
select /*+ inl_hash_join(j2) no_index_hash_join(j2) */ * from j1 join j2 on j1.a=j2.a
select /*+ inl_merge_join(j2) no_index_merge_join(j2) */ * from j1 join j2 on j1.a=j2.a
select /*+ hash_join(j2) no_hash_join(j2) */ * from j1 join j2 on j1.a=j2.a
select /*+ merge_join(j2) no_merge_join(j2) */ * from j1 join j2 on j1.a=j2.a
select sum(t2.b) over (order by a) from t left join t t2 using(a)
set tidb_isolation_read_engines='tiflash,tidb'
prepare s from 'insert into a select * from a'
prepare s from 'update a set x=1'
insert into a select * from a
prepare s from 'select * from a'
set tidb_isolation_read_engines='tikv,tiflash,tidb'
create materialized view log on a(x)
create table mvb(id int primary key, a int, b int not null)
create materialized view log on mvb(a,b)
create materialized view m1(a,s,c) as select a,sum(b),count(1) from mvb group by a
select sleep(1.1)
set @t=now(6)
select sleep(1.1)
create table nn(a int)
select * from nn as of timestamp @t join b on 1
select * from b join nn as of timestamp @t on 1
select * from nn as of timestamp @t
select * from nn as of timestamp @t, nosuch
select * from b as of timestamp @t join a on 1
