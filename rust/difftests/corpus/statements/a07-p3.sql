create table n(k int, s varchar(10))
insert into n values (1,'1'),(2,'2'),(3,null)
create table d(n int, m varchar(10))
insert into d with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select * from c
select * from d
update n set s=(with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select max(m) from c)
select * from n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select (select m from c limit 1) from n
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,(select m from c limit 1 offset 1) is null from n join (select 1 n) x
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select group_concat(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select approx_count_distinct(m), bit_or(m), json_arrayagg(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select any_value(m) is null from c where n=2
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select first_value(m) over (order by n desc) is null from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select lag(m) over (order by n) is null, lead(m) over (order by n) is null from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) over (partition by m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select rank() over (order by m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c a left join n on a.m=n.k where n.k is null
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select /*+ merge_join(a,b) */ count(*) from c a join c b on a.m=b.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select /*+ tidb_inlj(n) */ count(*) from c a join n on a.m=n.k
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select /*+ stream_agg() */ count(*),m is null from c group by m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*),m is null from c group by m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select distinct m is null, n from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from (select distinct m from c) x
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from (select m from c union select m from c) x
with recursive c(n,m) as (select 1,null union distinct select n+1,n from c where n<3) select count(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select cast(m as signed)+1, coalesce(m,'z'), if(m is null,1,2), m+0, case m when '1' then 'one' else 'o' end from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select exists(select 1 from c x where x.m=c.m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n, 1 in (select m from c) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select var_pop(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select avg(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select max(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select max(m+0),sum(m+0) from c
set tidb_hash_join_version='legacy'
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c a join c b on a.m=b.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(*) from c a join c b on a.m<=>b.m
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select k from n where s in (select m from c) order by k
select (select null) is null
select count(m), max(m) is null from (select null m union all select null) x
