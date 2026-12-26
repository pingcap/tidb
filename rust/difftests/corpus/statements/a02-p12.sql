create table t1(a int,b int)
create table t2(a int,b int,c int)
set tidb_opt_enable_semi_join_rewrite=1
explain format='brief' select a from t1 intersect select a from t2
explain format='brief' select a,b from t1 intersect select a,b from t2 where c>3
explain format='brief' select * from t1 where exists(select 1 from t2 where t2.a=t1.a and t1.b>3)
explain format='brief' select * from t1 where exists(select 1 from t2 where t2.a=t1.a and t2.b>3)
explain format='brief' select * from t1 where exists(select 1 from t2 where t2.a>t1.a)
explain format='brief' select * from (select sum(a) a,b from t1 group by b intersect select a,b from t2) z where z.a>=z.b
set tidb_opt_enable_semi_join_rewrite=0
explain format='brief' select * from t1 where exists(select /*+ semi_join_rewrite() */ 1 from t2 where t2.a=t1.a and t1.b>3)
explain format='brief' select a from t1 intersect select a from t2
