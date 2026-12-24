create table t(g int, b bit(20))
insert into t values(1,1),(1,2),(2,2),(3,null)
select count(distinct b) from t
select bit_or(b) over (partition by g) from t
