create table t(b bit(8), i int, e enum('a','b'), st set('a','b'),tm time(2),r double)
insert into t values (b'01',1,'a','a','-838:59:59',-1.5),(b'10',2,'b','a,b','838:59:59',1.5)
select elt(i,b), elt(b,i,'x') from t
select elt(b,i) from t
select elt(e,i,'z') from t
select elt(st,i,'z') from t
select elt(b,'a','b') from t
select elt(b,'a','b') from t where i=1
select addtime(tm,r) from t
select addtime(tm,'-1:0:0') from t
select addtime(tm,tm) from t
select subtime(tm,'1:0:0') from t
