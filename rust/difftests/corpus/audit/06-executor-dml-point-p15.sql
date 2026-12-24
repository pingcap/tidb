create table t(id int primary key,u int unique,a int,d datetime,dt date,ts timestamp null,ti time,y year,key(a),key(d),unique(dt))
insert into t values(1,1,1,'2020-01-01','2020-01-01','2020-01-01','10:00:00',2020)
-- expect-diff: open audit finding
select id from t where d='2020-01-01x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from t where d>'2020-01-01x'
-- expect-diff: open audit finding
show warnings
select id from t where d='1x'
show warnings
-- expect-diff: open audit finding
select id from t where dt='2020-01-01x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from t where ts='2020-01-01x'
-- expect-diff: open audit finding
show warnings
select id from t where ti='10:00:00x'
show warnings
select id from t where ti='x'
show warnings
-- expect-diff: open audit finding
select id from t where d='2020-01-01 1x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from t where d='2020-01-0x'
-- expect-diff: open audit finding
show warnings
select id from t where d='2020-13-01'
show warnings
select id from t where d=''
show warnings
select id from t where d in ('2020-01-01x','2020-01-01')
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from t where d between '2020-01-01x' and '2021-01-01'
-- expect-diff: open audit finding
show warnings
insert into t(id,d) values(2,'2020-01-01x')
insert into t(id,d) values(2,'2020-01-0x')
insert ignore into t(id,d) values(2,'2020-01-01x')
show warnings
update t set d='2020-01-02x' where id=1
update ignore t set d='2020-01-02x' where id=1
show warnings
select id,d from t
-- expect-diff: open audit finding
delete from t where d='2020-01-01x'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
update t set a=1 where d='2020-01-01x'
-- expect-diff: open audit finding
show warnings
select cast('2020-01-01x' as datetime)
show warnings
select cast('2020-01-01x' as date)
select date_add('2020-01-01x',interval 1 day)
show warnings
select datetime '2020-01-01x'
select id from t where u=1.5
select id from t where u='1.5'
select id from t where id=1.5 or u=2
select id from t where id=''
show warnings
select id from t where id=' 1 '
select id from t where id=true
select id from t where id='1e0'
select id from t where id=x'31'
select id from t where id=b'1'
select id from t where id=1 and id='1'
select id from t where y=20
select id from t where y='2020'
select id from t where y=2020.0
