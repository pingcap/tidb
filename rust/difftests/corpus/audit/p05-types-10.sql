select cast('1:1:1 .5' as time(3)), cast('10:11:' as time), cast('9223372036854775808' as time)
create table t(a time)
insert into t values('000000112233')
select a from t
