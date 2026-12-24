create table t(id int primary key auto_increment, a datetime, b timestamp null, c date, d datetime(3))
set sql_mode='STRICT_TRANS_TABLES,ALLOW_INVALID_DATES'
-- expect-diff: open audit finding
insert into t(a,b,c,d) values('2020-10-10T10:11:12z','2020-10-10T10:11:12z','2020-10-10T10:11:12z','2020-10-10T10:11:12z')
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
insert into t(a) values('2020-10-10a')
insert into t(a) values('2020-10-32')
-- expect-diff: open audit finding
select * from t
set sql_mode='NO_ZERO_DATE,NO_ZERO_IN_DATE,STRICT_TRANS_TABLES'
insert into t(a) values('2020-10-10a')
-- expect-diff: open audit finding
select * from t
set sql_mode='STRICT_TRANS_TABLES'
-- expect-diff: open audit finding
insert into t(a) values('2020-10-10a')
-- expect-diff: open audit finding
select * from t
set sql_mode='STRICT_TRANS_TABLES,NO_ZERO_DATE'
insert into t(a) values('2020-10-10a')
set sql_mode='STRICT_TRANS_TABLES,NO_ZERO_IN_DATE'
-- expect-diff: open audit finding
insert into t(a) values('2020-10-10a')
-- expect-diff: open audit finding
select * from t
set sql_mode=''
insert into t(a) values('2020-10-10a')
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select * from t
