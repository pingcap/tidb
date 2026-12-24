create table t(a int, c decimal(10,2), tm time, bi bigint unsigned, d date)
insert into t values(1,1,'10:00:00',1,'2020-02-29')
select a from t where c=1 and length(c)=4
select a from t where tm='100000' and length(tm)=8
select a from t where d='2020-02-29' and d in (20200229)
select a from t where bi=1 and bi-2 > 0
