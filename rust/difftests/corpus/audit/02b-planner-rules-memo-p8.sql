create table t(a int, b int, c int)
insert into t values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1),(3,3,3)
create table o(x int)
insert into o values(1),(2),(3),(null)
select x, (select count(*) from (select sum(c) over (partition by c order by b) as a, c from t) w where w.c < o.x) from o
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c = o.x) from o
select x, (select count(*) from (select sum(c) over (partition by a) as a, c from t) w where w.c = o.x) from o
select x, (select count(*) from (select sum(c) over () as a, c from t) w where w.c < o.x) from o
select x, (select count(*) from (select count(*) as a, c from t group by c) w where w.c < o.x) from o
select x, (select count(*) from (select distinct c from t) w where w.c < o.x) from o
select x, (select count(*) from (select c from t limit 100) w where w.c < o.x) from o
select x, (select count(*) from (select c from t union all select b from t) w where w.c < o.x) from o
select x, (select max(a) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
select x from o where exists (select 1 from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x)
select x, (select /*+ no_decorrelate() */ count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
-- expect-diff: open audit finding
explain format='brief' select x, (select count(*) from (select sum(c) over (partition by c order by b) as a, c from t) w where w.c < o.x) from o
create table pr(a int, b int)
create table z(b int, s int)
insert into pr values(7,-1),(2,0),(2,null)
select pr.a, x.b, (select 1 from pr y where y.b = x.b) from pr right join (select count(*) as b from z) x on pr.a = x.b
select x.b, (select 1 from pr y where y.b = x.b) from pr right join (select count(*) as b from z) x on pr.a = x.b
select x.b, (select 1 from pr y where y.b = x.b) from pr join (select count(*) as b from z) x
select x.b, (select 1 from pr y where y.b = x.b) from (select count(*) as b from z) x
select x.b, (select 1 from pr y where y.b = x.b) from (select 0 as b) x left join pr on pr.a=x.b
explain format='brief' select x.b, (select 1 from pr y where y.b = x.b) from pr right join (select count(*) as b from z) x on pr.a = x.b
