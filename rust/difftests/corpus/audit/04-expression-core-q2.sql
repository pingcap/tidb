create table t(id int primary key, f double, r float, j json, ts timestamp, s varchar(20), d date, key(f))
insert into t values (1,0,0,'1','2020-01-01','a','2020-01-01'),(2,-0e0,-0e0,'"a"','2021-01-01','b','2021-01-01'),(3,1,1,'2',null,'c',null),(4,-1,-1,'2',null,'c',null)
select id from t where f=-0e0
select id from t where f>-0e0
select id from t where f>-0.0
select id from t where r>-0.0
-- expect-diff: open audit finding
select id from t where r>=-0e0
-- expect-diff: open audit finding
select id from t ignore index(f) where f=-0e0
-- expect-diff: open audit finding
select id from t ignore index(f) where f>-0e0
select id from t ignore index(f) where f<=-0.0
select id from t ignore index(f) where f<=-0
-- expect-diff: open audit finding
select id from t ignore index(f) where f<=0*-1e0
-- expect-diff: open audit finding
select id from t ignore index(f) where f in (-0e0,1)
-- expect-diff: open audit finding
select id from t ignore index(f) where f between -0e0 and 1
-- expect-diff: open audit finding
select sum(f*-0e0) from t
-- expect-diff: open audit finding
select max(if(f>1,1,-0e0)) from t
select id from t order by f*-0e0,id limit 2
-- expect-diff: open audit finding
select id from t where if(f>-0e0,1,0)
-- expect-diff: open audit finding
select count(*) from t group by f+-0e0
-- expect-diff: open audit finding
select id from t where s=round(-0.2e0)
-- expect-diff: open audit finding
select id from t where f+0=round(-0.2e0)
select id from t where f>=ceil(-0.5e0)
-- expect-diff: open audit finding
select id from t where r=truncate(-0.5e0,0)
-- expect-diff: open audit finding
update t set s='z' where r=-0e0
-- expect-diff: open audit finding
delete from t where r=-0e0
-- expect-diff: open audit finding
select id,s from t
prepare p from 'select id from t where r>?'
set @a=-0e0
-- expect-diff: open audit finding
execute p using @a
set @a=0e0
execute p using @a
set @a=-0e0
-- expect-diff: open audit finding
execute p using @a
-- expect-diff: open audit finding
select id from t where r=-0.0e0 or id=1
set time_zone='America/New_York'
select id from t where ts='2020-03-08 02:30:00'
-- expect-diff: open audit finding
select id from t where ts>'2020-03-08 02:30:00'
select id from t where ts=timestamp'2020-03-08 02:30:00'
select id from t where ts=cast('2020-03-08 02:30:00' as datetime)
show warnings
-- expect-diff: open audit finding
select id from t where ts>'1960-01-01'
-- expect-diff: open audit finding
select id from t where ts<'2200-01-01'
select id from t where d>'2020-02-30'
select id from t where concat(ts,'2020-03-08 02:30:00')='1'
