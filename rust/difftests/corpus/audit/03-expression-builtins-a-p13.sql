create table q(id int primary key, en enum('a','3'), st set('a','3'), f float, d6 datetime(6), d decimal(20,4), tm time, t6 time(6), bi bigint, s varchar(200), sj json)
insert into q values(1,'3','3',0.1,'9999-12-31 23:59:59.999999',20240131123456.0000,'838:59:59','838:59:59',-9223372036854775807,'',null)
-- expect-diff: open audit finding
update q set s=json_quote(en)
-- expect-diff: open audit finding
update q set s=json_unquote(en)
-- expect-diff: open audit finding
update q set sj=json_quote(st)
update q set s=json_valid(en)
select s from q
update q set s=round(f,11)
select s from q
update q set s=addtime(t6,tm)
select s from q
update q set s=addtime(d,tm)
select s from q
update q set s=addtime(d,3)
select s from q
update q set s=subtime(d6,-1)
select s from q
update q set s=truncate(bi,cast('10:00:00' as time))
select s from q
update q set s=timestamp(bi*0)
select s from q
update q set s=unix_timestamp(f)
select s from q
update q set s=round(f,2)
select s from q
update q set s=maketime(1,2,1e-10)
select s from q
@select truncate(bi,100000) from q
@select truncate(-9223372036854775807,-99999999999)
@select truncate(-9223372036854775807,-19),truncate(-9223372036854775807,-100000),truncate(-123,-2147483649),truncate(-123,99999999999)
@select round(-9223372036854775807,-19),round(123,-2147483649),truncate(123.45,2147483648),truncate(123.45,-2147483649),truncate(1.5e0,4294967297)
@select addtime(t6,tm),addtime('838:59:59','1:0:0'),subtime('-838:59:59','1:0:0') from q
@select id,unix_timestamp(f),unix_timestamp(d) from q
