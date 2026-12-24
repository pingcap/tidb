create table e(id int primary key, y year, z int, v varbinary(20), en enum('5','10'), bn binary(4), s varchar(60), j json, bt bit(10), i int, f float, d decimal(20,4))
insert into e values(1,0,0,x'3132ff','10',x'01ff','',null,2,0,0.1,0)
update e set s=date(y)
select s from e
update e set s=date(z)
select s from e
update e set s=date(0)
select s from e
@select date(0),date('0000-00-00'),timestamp(0),timestamp('0000-00-00'),last_day(0),dayofmonth(0),month(0),to_days(0),year(0) from e
update e set s=year(z),i=month(z)
select s,i from e
update e set s=day(z),i=dayofmonth(z)
update e set s=last_day(z)
update e set s=monthname(z)
update e set i=week(z)
update e set i=unix_timestamp(z)
select i from e
update e set i=unix_timestamp(f)
update e set i=hour(z),s=time(z)
select s,i from e
update e set i=microsecond(z)
update e set s=if(v,'t','f')
select s from e
-- expect-diff: open audit finding
update e set s=if(bn,'t','f')
select s from e
update e set i=v or 0
select i from e
update e set i=(v and 1)
update e set i=not v
-- expect-diff: open audit finding
update e set s=concat(v)
-- expect-diff: open audit finding
update e set s=ltrim(bn)
update e set v=binary bt
select hex(v) from e
update e set v=x'3132ff'
update e set i=elt(en,1,2)
select i from e
update e set i=elt(en,'a','b')
update e set s=repeat('a',en)
select s from e
update e set s=substr('abcdef',en)
update e set s=substr('abcdef',bt)
select s from e
update e set s=lpad('a',bt,'b')
update e set s=space(bt)
update e set s=char(bt)
update e set s=conv(bt,10,2)
update e set s=format(1234.5,bt)
update e set s=substring_index('a.b.c','.',bt)
select s from e
update e set s=sec_to_time(bt)
update e set s=from_days(bt)
update e set s=maketime(bt,bt,bt)
select s from e
update e set s=period_add(bt,1)
update e set s=makedate(2024,bt)
select s from e
update e set s=json_extract('[1,2]',concat('$[',bt-1,']'))
select s from e
update e set s=from_unixtime(bt)
update e set s=week('2024-01-01',bt)
update e set s=left('abcdef',bt),i=strcmp(bt,2)
select s,i from e
update e set s=interval(bt,1,2,3)
select s from e
update e set i=interval(en,1,2,3)
select i from e
update e set s=bt+0,i=bt|1
select s,i from e
update e set s=inet_ntoa(bt)
update e set s=-bt
update e set s=abs(bt)
update e set s=round(bt),i=ceil(bt)
update e set s=pow(bt,2)
update e set s=mod(bt,3)
update e set s=bin(bt),i=ord(bt)
select s,i from e
update e set s=oct(bt)
update e set s=hex(bt)
select s from e
-- expect-diff: open audit finding
update e set s=regexp_substr('abc','.',bt)
-- expect-diff: open audit finding
update e set s=regexp_substr('abc','.',1,bt)
-- expect-diff: open audit finding
select s from e
update e set s=json_array(bt)
select s from e
update e set s=json_object('a',en)
select s from e
update e set j=json_array(en,v,y,d,f)
select j from e
update e set s=tidb_shard(bt)
update e set s=crc32(bt)
update e set s=md5(bt)
update e set s=aes_encrypt(bt,'a') is null
update e set s=field(bt,1,2)
select s from e
update e set s=field(en,'5','10')
select s from e
update e set s=greatest(bt,3),i=least(en,'9')
select s,i from e
update e set s=weight_string(bt) is null
update e set s=bit_count(bt),i=bit_count(v)
select s,i from e
update e set s=bt<<1,i=~bt
update e set s=timestampdiff(day,20240101,20240102)
update e set s=addtime(bt,bt)
update e set s=date_format(20240102,bt)
update e set s=str_to_date(bt,'%d')
update e set s=convert(bt using utf8mb4)
select hex(s) from e
update e set s=cast(bt as json)
select s from e
update e set s=cast(en as json)
select s from e
