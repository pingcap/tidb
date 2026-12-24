create table t(id int primary key auto_increment, a datetime, y year)
insert into t(y) values(18446744073709551615)
set sql_mode=''
-- expect-diff: open audit finding
insert into t(y) values(18446744073709551615)
-- expect-diff: open audit finding
insert into t(y) values(1e30)
insert into t(y) values('0000')
insert into t(y) values('00')
insert into t(y) values('0')
insert into t(y) values(0)
insert into t(y) values('0070')
insert into t(y) values('70'),(70),('1900'),(1900),(1901),(2155),(2156),(-1),('abc'),('12abc'),('2020.6'),(2020.6),(2020.4),(null),('2020-10-10'),(date'2020-10-10'),(time'10:10:10'),(99.5),(true),(json_extract('2020','$')),(0x7E4),(b'11')
show warnings
-- expect-diff: open audit finding
select id,y from t
set sql_mode=default
insert into t(y) values('0000')
insert into t(y) values('0070')
insert into t(y) values(2020.6)
insert into t(y) values('2020.6')
insert into t(y) values('12abc')
insert into t(y) values(99.5)
insert into t(y) values(date'2020-10-10')
insert into t(y) values(time'10:10:10')
insert into t(y) values(18446744073709551615)
-- expect-diff: open audit finding
select id,y from t
-- expect-diff: open audit finding
select cast('0000' as year),cast('70' as year),cast(70 as year),cast('2020-10-10' as year),cast(2020.6 as year),cast(-1 as year),cast(3000 as year),cast(date'2020-10-10' as year),cast('abc' as year),cast(null as year),cast(time'10:10:10' as year)
show warnings
