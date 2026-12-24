create table t(a int primary key,b int)
create view v as select * from t
explain format='brief' select * from v where a=1 for update
explain format='brief' select * from v for update
explain format='brief' select * from (select * from t) v for update
