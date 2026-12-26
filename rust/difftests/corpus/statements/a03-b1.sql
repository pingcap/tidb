-- 23
create table d23(a decimal(65,0), b decimal(40,30), c decimal(65,30))
insert into d23 values(12345678901234567890123456789012345678901234567890123456789012345,1.234567890123456789012345678901,1.234567890123456789012345678901)
select a+b from d23
select a-b from d23
select b-a from d23
select a*b from d23
select c*b from d23
select c*c*c from d23
select a%b from d23
select b%a from d23
select a/b from d23
select a div b from d23
select -a+b from d23
select round(a,30) from d23
select round(a,1) from d23
select truncate(a,30) from d23
select sum(a+b) from d23
select avg(a) from d23
select 12345678901234567890123456789012345678901234567890123456789012345+1.234567890123456789
select 12345678901234567890123456789012345678901234567890123456789012345*1.234567890123456789012345678901
select round(12345678901234567890123456789012345678901234567890123456789012345,30)
select 1 from d23 where a+b>1
select a from d23 where round(a,30)>1
create table d23s(x decimal(65,30))
insert into d23s select a+b from d23
insert into d23s values(12345678901234567890123456789012345678901234567890123456789012345+1.234567890123456789012345678901)
update d23 set c=a+b
set sql_mode=''
select a+b from d23
update d23 set c=a+b
set sql_mode=default
set tidb_enable_vectorized_expression=0
select a+b from d23
select round(a,30) from d23
set tidb_enable_vectorized_expression=default
-- 25
create table q25(id int primary key, bt bit(10), s varchar(60), en enum('a','b'))
insert into q25 values(1,2,'x','b')
update q25 set s=regexp_substr('abc','.',bt)
update q25 set s=regexp_substr('abc','.',1,bt)
update q25 set s=regexp_instr('abc','.',bt)
update q25 set s=regexp_instr('abcabc','a',1,bt,bt-1)
update q25 set s=regexp_replace('abc','.','z',bt)
update q25 set s=regexp_replace('abc','.','z',1,bt)
update q25 set s=regexp_substr('abc','.',en)
select regexp_substr('abc','.',x'02')
set tidb_enable_vectorized_expression=0
select regexp_substr('abc','.',bt),regexp_instr('abc','.',bt),regexp_replace('abc','.','z',1,bt) from q25
set tidb_enable_vectorized_expression=default
-- 27
create table q27(id int primary key, en enum('a','b','"c"'), st set('x','y'), s varchar(60),bt bit(8),b varbinary(9))
insert into q27 values(1,'a','x,y','x',65,x'ff')
update q27 set s=json_quote(en)
select s from q27
update q27 set s=json_unquote(en)
select s from q27
update q27 set s=json_quote(st)
select s from q27
update q27 set s=json_unquote(st)
select s from q27
update q27 set s=json_quote(bt)
update q27 set s=json_unquote(bt)
update q27 set s=json_quote(b)
update q27 set en='"c"'
update q27 set s=json_unquote(en)
select s from q27
update q27 set s=json_unquote(x'41')
set tidb_enable_vectorized_expression=0
select json_quote(en),json_unquote(en),json_quote(st),json_unquote(st) from q27
select json_unquote(bt) from q27
set tidb_enable_vectorized_expression=default
select json_quote(1)
select json_unquote(1)
select json_unquote(1.5)
-- 28
create table k28(d decimal(65,0), dt datetime, s varchar(30), t time, e decimal(65,30))
insert into k28 values(99999999999999999999999999999,'9999-12-31 23:59:59','9999-12-31 23:59:59','1:0:0',20200101.5)
select date_add(d,interval 1 day) from k28
select date_sub(d,interval 1 day) from k28
select date_add(d,interval 1 hour) from k28
select date_add(-d,interval 1 day) from k28
select date_add(e,interval 1 day) from k28
select date_add(99999999999999999999999999999,interval 1 day)
select date_add(9999999999999999999,interval 1 day)
select date_add(9223372036854775807,interval 1 day)
select date_add(18446744073709551615,interval 1 day)
select date_add(20201301.5,interval 1 day)
select cast(d as datetime) from k28
select cast(d as date) from k28
select date(d) from k28
select year(d) from k28
select cast(99999999999999999999999999999 as datetime)
update k28 set s=date_add(d,interval 1 day)
select date_add(1e30,interval 1 day)
-- 29
create table k29(id int primary key, v bigint, tm time, i int, u bigint unsigned, d decimal(65,0), f double)
insert into k29 values(1,9223372036854775807,null,null,18446744073709551615,99999999999999999999999999999,1e30)
select cast(9223372036854775807 as time), cast(8395959 as time)
select cast(8385959 as time), cast(8385960 as time), cast(8386000 as time)
select cast(-8395959 as time)
select cast(-9223372036854775808 as time)
select cast(1236161 as time)
select cast(10000000000 as time), cast(9999999999 as time)
select cast(20200101010101 as time), cast(20201301010101 as time)
select cast(18446744073709551615 as time)
select cast(8395959.5 as time)
select cast(8395959e0 as time)
select cast(1e30 as time)
select cast(v as time),cast(u as time) from k29
select cast(d as time) from k29
select cast(f as time) from k29
select hour(v),minute(v),second(v),microsecond(v) from k29
select hour(8395959)
select time_to_sec(8395959)
update k29 set tm=cast(v as time)
update k29 set tm=cast(8395959 as time)
update k29 set tm=cast(-8395959 as time)
update k29 set tm=cast(u as time)
update k29 set tm=cast(1236161 as time)
update k29 set i=hour(v)
update k29 set i=time_to_sec(v)
update k29 set tm=v
update k29 set tm=8395959 where id=1
update k29 set tm=addtime(v,'1:0:0')
set tidb_enable_vectorized_expression=0
select cast(v as time),cast(u as time) from k29
set tidb_enable_vectorized_expression=default
