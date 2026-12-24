create table t(id int primary key auto_increment, a int, b int, key ia(a), key iab(a,b))
insert into t(a,b) values (1,1),(1,2),(2,3),(2,4),(3,5),(3,6),(4,7),(5,8),(6,9),(7,10)
insert into t(a,b) select a+10,b from t
insert into t(a,b) select a+100,b from t
analyze table t all columns with 0 topn
insert into t(a,b) select a+1000,b from t
insert into t(a,b) values (null,1)
explain format='brief' select * from t use index(ia) where a is null
-- expect-diff: open audit finding
explain format='brief' select * from t use index(iab) where a is null
explain format='brief' select a from t ignore index(ia,iab) where a is null
explain format='brief' select * from t use index(iab) where a is null and b<3
explain format='brief' select * from t use index(ia) where a is null or a<0
