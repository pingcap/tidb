drop database if exists a07
create database a07
use a07
drop table if exists w,wd,n,c,t
create table w(id int, i int)
insert into w values (1,1),(2,2),(3,3),(4,null)
prepare p from 'select id,sum(i) over (order by i range ? preceding) from w'
set @a=1
execute p using @a
set @a=null
execute p using @a
set @a=-1
execute p using @a
set @a='z'
execute p using @a
set @a=0
execute p using @a
prepare p2 from 'select id,sum(i) over (order by i range between ? preceding and ? following) from w'
set @a=1, @b=1
execute p2 using @a,@b
set @b=null
execute p2 using @a,@b
prepare p3 from 'select id,sum(i) over (order by i range between current row and ?+1 following) from w'
execute p3 using @a
prepare p4 from 'select id,sum(i) over (order by i range -1 preceding) from w'
create table wd(id int, d date)
insert into wd values (1,'2024-01-01'),(2,'2024-01-02'),(3,'2024-01-04')
prepare p5 from 'select id,count(*) over (order by d range interval ? day preceding) from wd'
execute p5 using @a
set @b=-1
execute p5 using @b
drop table if exists w,wd,n,c,t
create table w(id int, i int, u bigint unsigned)
insert into w values (1,1,1),(2,2,2),(3,3,3)
select id,sum(i) over (order by i range between current row and 18446744073709551615 following) from w
select id,sum(i) over (order by i range 9223372036854775808 preceding) from w
select id,sum(i) over (order by u range between current row and 18446744073709551615 following) from w
select id,sum(i) over (order by u range 9223372036854775808 preceding) from w
select id,sum(i) over (order by u range between current row and 100 following) from w
select id,sum(i) over (order by u range x'01' preceding) from w
select id,sum(i) over (order by u range x'ffffffffffffffff' preceding) from w
select id,sum(i) over (order by u range true preceding) from w
select id,sum(i) over (order by u range (1+1) preceding) from w
select id,sum(i) over (order by u range cast(18446744073709551615 as unsigned) preceding) from w
drop table if exists w,wd,n,c,t
create table n(k int, s varchar(10))
insert into n values (1,'1'),(2,'2'),(3,null)
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select max(m) is null, min(m) is null, sum(n) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from (select m from c group by m) x
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(distinct m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,count(m) over () from c order by n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c a join c b on a.m=b.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c a join c b on a.m<=>b.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select k from n where s in (select m from c) order by k
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n from c where m is not null order by n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,hex(m),length(m) from c order by n
with recursive c(n,m) as (select 1,null union all select n+1,'ab' from c where n<3) select n,concat(m,'x'),m='ab' from c order by n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select m from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,sum(m) from c group by n order by n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n from c order by m,n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n from c order by m desc,n limit 2
drop table if exists w,wd,n,c,t
create table c(a int, b int, primary key(a), constraint c1 check (a>0), constraint c2 check (b>0) not enforced)
select constraint_schema,constraint_name,table_name,constraint_type from information_schema.table_constraints where table_schema='a07' and table_name='c' order by constraint_name
select constraint_name from information_schema.table_constraints where table_schema='a07' and constraint_name='c1'
drop table if exists w,wd,n,c,t
create table t(id int primary key, k int, g int, v vector(2))
insert into t values (1,1,1,'[1,2]'),(2,1,2,'[3,4]'),(3,2,1,null),(4,3,1,'[5,6]')
select a.id,b.id,a.v,b.v from t a left join t b on a.k=b.k and b.g=1 order by a.id,b.id
select /*+ hash_join(a,b) */ a.id,b.v from t a join t b on a.k=b.k and a.v<>b.v order by a.id
select /*+ hash_join(a,b) */ a.id,vec_l2_distance(a.v,b.v)>1 from t a join t b on a.k=b.k order by a.id,b.id
select /*+ hash_join(a,b) */ a.id,b.id from t a join t b on a.v=b.v order by a.id
select a.id from t a where a.k in (select k from t b where b.v<>a.v) order by a.id
