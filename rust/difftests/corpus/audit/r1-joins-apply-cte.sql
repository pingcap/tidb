create table c1(a double, d decimal(10,1), d2 decimal(10,3), s varchar(10) collate utf8mb4_general_ci, b varchar(10) collate utf8mb4_bin, j json, dt datetime(3), e enum('a','b'))
insert into c1 values (0,1.0,1.000,'a','a','1','2020-01-01 00:00:00.5','a'),(-0.0,2.5,2.500,'A','A ','1.0','2020-01-01 00:00:00.500','b'),(null,null,null,null,null,null,null,null)
with recursive c as (select a from c1 union distinct select -a from c) select count(*) from c
with recursive c as (select s from c1 union distinct select upper(s) from c) select count(*) from c
with recursive c as (select b from c1 union distinct select concat(b,' ') from c where length(b)<4) select count(*) from c
with recursive c as (select cast(d as decimal(10,3)) x from c1 union distinct select d2 from c join c1) select count(*), sum(x) from c
with recursive c as (select j from c1 union distinct select cast(j as json) from c) select count(*) from c
with recursive c as (select dt from c1 union distinct select date_add(dt, interval 0 second) from c) select count(*) from c
with recursive c as (select e from c1 union distinct select e from c) select count(*) from c
with recursive c(n) as (select 1 union all select n+1 from c where n<10) select * from c order by n limit 3
with recursive c(n) as (select 1 union all select n+1 from c limit 5 offset 2) select * from c
with recursive c(n) as (select 1 union all select n+1 from c) select count(*) from c
with recursive c(n,p) as (select 1,cast('x' as char(3)) union all select n+1,concat(p,'y') from c where n<5) select * from c
set cte_max_recursion_depth=3
with recursive c(n) as (select 1 union all select n+1 from c where n<4) select * from c
with recursive c(n) as (select 1 union all select n+1 from c where n<5) select * from c
