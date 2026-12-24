create table t(a int,b int)
create table s(a int,b int)
insert into t values(1,1),(2,2)
insert into s values(1,10),(2,20)
select t.b, sum(s.b) over () r from t join s on t.a=s.a
