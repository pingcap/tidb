create table t(k int, d date, dt datetime)
insert ignore into t values(1,'0000-00-00','0000-00-00'),(2,'2020-01-01','2020-01-01')
explain format='brief' delete from t where d='0000-00-00'
explain format='brief' select * from t where d='0000-00-00'
explain format='brief' delete from t where d='2020-01-01'
explain format='brief' delete from t where d in ('0000-00-00','2020-01-01')
begin
insert into t values(5,'2020-01-01',null)
-- expect-diff: open audit finding
delete from t where d='0000-00-00'
rollback
select * from t
show warnings
