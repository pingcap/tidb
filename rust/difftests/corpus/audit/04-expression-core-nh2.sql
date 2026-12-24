create table t(id int primary key, a int, b int, c varchar(20), d varchar(20), e int, j json, key ia(a), key ib(b), key mj((cast(j as signed array))))
insert into t values(1,1,1,'x','x',1,'[1,2]'),(2,1,1,'q','x',1,'[1,2]'),(3,1,1,'x','q',null,'[1,2]'),(4,1,1,'q','q',2,'[1,2]'),(5,2,2,'q','q',2,'[3]')
select id from t where 1 member of (j) and 2 member of (j) and c not like 'x%' and d not like 'x%' order by id
select /*+ use_index_merge(t,mj) */ id from t where json_contains(j,'[1,2]') and c not like 'x%' and d not like 'x%' order by id
select /*+ use_index_merge(t,mj,ia) */ id from t where 1 member of (j) and a=1 and c not like 'x%' and d not like 'x%' order by id
select /*+ use_index_merge(t,mj,ia) */ id from t where 1 member of (j) and a=1 and (c not like 'x%' or id>100) and (d not like 'x%' or id>100) order by id
select /*+ use_index_merge(t,ia,ib) */ id from t where a=1 and b=1 and (c not like 'x%' or id>100) and (d not like 'x%' or id>100) order by id
select /*+ use_index_merge(t,ia,ib) */ id from t where a=1 and b=1 and id in (c,1,2) and id in (1,c,2) order by id
select /*+ use_index_merge(t,ia,ib) */ id from t where a=1 and b=1 and e is not null and c not like 'x%' order by id
delete /*+ use_index_merge(t,ia,ib) */ from t where a=1 and b=1 and e is not null and c not like 'x%'
select id from t order by id
create table g(a varchar(9), b varchar(9), c int)
insert into g values('x','y',1),('y','x',2),('y','y',3)
select a like 'x%', a not like 'x%' p, b not like 'x%' q, count(*) from g group by a like 'x%', a not like 'x%', b not like 'x%' with rollup
select a not like 'x%' p, b not like 'x%' q, count(*), grouping(a not like 'x%') from g group by a not like 'x%', b not like 'x%' with rollup
select not (a like 'x%') p, not (b like 'x%') q from g order by not (a like 'x%'), not (b like 'x%')
select 1 from g x join g y join g z where x.a not like 'x%' and y.b not like 'x%' and x.c=y.c and y.c=z.c
