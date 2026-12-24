create table t(a int,b int,c int)
insert into t values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1),(3,3,3)
create table o(x int)
insert into o values(1),(2),(3),(null)
select x,(select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
