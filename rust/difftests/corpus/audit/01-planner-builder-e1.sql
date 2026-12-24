create table t(id int primary key, a int, b varchar(10), c varchar(10) character set latin1, e enum('x','y'), j json, d datetime(3), n decimal(10,2) not null default 1.5, vb varbinary(10))
insert into t values(1,1,'a','a','x','[1,2]','2020-01-01 01:02:03.456',2.5,'a'),(2,null,'B','B','y','{"a":1}','2021-01-01',3,'B')
select case (1,2) when (1,2) then 1 else 2 end
select case (1,2) when 1 then 1 else 2 end
select case 1 when (1,2) then 1 else 2 end
select case a when 1 then (1,2) end from t
select case 'a' when 1 then 'x' when 'a' then 'y' end
show warnings
select case 1/0 when null then 1 else 2 end
show warnings
select case a when '1x' then 1 else 2 end from t order by id
show warnings
select case j when '[1,2]' then 1 else 2 end from t order by id
select case j when cast('[1,2]' as json) then 1 else 2 end from t order by id
select case e when 1 then 1 when 'y' then 2 end from t order by id
select case when 1/0 then 1 end
show warnings
-- expect-diff: open audit finding
select (1,2) member of ('[1,2]')
-- expect-diff: open audit finding
select 1 member of ((1,2))
select (1,2) collate utf8mb4_bin
select 1 collate utf8mb4_bin
select 1 collate binary
select null collate utf8mb4_bin
select a collate utf8mb4_bin from t
select a collate binary from t order by id
select e collate utf8mb4_bin from t
select e collate utf8mb4_general_ci from t
select concat(e) collate utf8mb4_general_ci from t order by id
select j collate utf8mb4_bin from t order by id
select j collate latin1_bin from t
select b collate utf8mb4_general_ci = 'A' from t order by id
select c collate utf8mb4_bin from t
select c collate latin1_bin from t order by id
select vb collate binary from t order by id
select vb collate utf8mb4_bin from t
select b collate nosuch from t
select '1' collate UTF8MB4_BIN
select b collate utf8mb4_bin collate utf8mb4_general_ci = 'A' from t order by id
select (b collate utf8mb4_bin) = (b collate utf8mb4_general_ci) from t
select +(1,2)
select -(1,2)
select not (1,2)
select (1,2) is null
select (1,2) is true
select (1,2) like 'a'
select 'a' like (1,2)
select 'a' regexp (1,2)
select 'a' ilike 'A'
select b not ilike 'A' from t order by id
select (1,2) between 1 and 2
select 1 between (1,2) and 2
select ifnull((1,2),1)
select if((1,2),1,2)
select nullif((1,2),1)
select nullif(1,(1,2))
-- expect-diff: open audit finding
select nullif(1)
select ifnull(1)
select nullif(a,1), nullif(n,2.5), nullif(b,'a'), nullif(e,'x'), nullif(j,'[1,2]') from t order by id
select ifnull(n,1), ifnull(id,'x'), ifnull(id,5) from t order by id
create table tt as select nullif(a,1) x1, nullif(n,2.5) x2, nullif(b,'a') x3, nullif(e,'x') x4, ifnull(n,1) x5, ifnull(id,'x') x6, ifnull(id,5) x7, case a when 1 then n else id end x8 from t
show create table tt
select greatest((1,2),1)
select concat((1,2),1)
select cast((1,2) as char)
select convert((1,2) using utf8mb4)
select extract(day from (1,2))
select date_add((1,2), interval 1 day)
-- expect-diff: open audit finding
select date_add('2020-01-01', interval (1,2) day)
select date_add('2020-01-01', interval '1:1' minute_second)
select adddate('2020-01-01', 5), subdate('2020-01-01', '5')
select timestampadd(day,1,(1,2))
select timestampdiff(day,'2020-01-01',(1,2))
select position((1,2) in 'a')
select trim((1,2) from 'a')
select trim(both from ' a '), trim(leading 'x' from 'xxa'), trim(trailing from 'a  ')
select weight_string((1,2))
select weight_string('ab' as char(3)), hex(weight_string('ab' as binary(3)))
select char((1,2))
select char(65 using nosuch)
select char(65,66 using latin1), char(65.6,'66x')
show warnings
select cast('12:00:00' as time(7))
select cast(1 as datetime(7))
-- expect-diff: open audit finding
select cast('a' as char(5) character set nosuch)
select cast('a' as char(5) character set latin1) collate latin1_bin
select cast('a' as char(5) character set binary)
select cast(a as char(1) character set ascii) from t order by id
select cast('[1,2]' as signed array)
select grouping((1,2)) from t group by a with rollup
select grouping(a) from t group by a
select grouping(b) from t group by a with rollup
select grouping(a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a,a) from t group by a with rollup
select a+(1,2) from t
select (1,2) and 1
select 1 or (1,2)
select 1 xor (1,2)
select 1 in ((1,2))
select (1,2) in (1,2)
select (1,2) in ((1,2),(3,4))
select (1,2) in ((1,2),(3,4,5))
select (a,b) in ((1,'a')), (b,a) not in (('a',1)) from t order by id
select (1,(2,3)) = (1,(2,3))
select (1,(2,3)) in ((1,(2,3)))
select row(1,2) <=> row(1,null)
select nextval(nosuch)
select test.nosuchf(1)
select nosuchf(1)
select getvar('a')
select setvar('a',1)
-- expect-diff: open audit finding
select `values`(a) from t
select values(a) from t order by id
select (@x:=5)+1, @x
select @x:=a from t order by id
select @x, @X, @`x`
select default(n) from t order by id
select default(a), default(b), default(e) from t order by id
select default(id) from t
select default(n)+1 from (select * from t) q order by id
select default(z) from t
select default(n) from t x, t y
select _latin1'a' = _utf8mb4'a', _binary'a', _utf8mb4'a' collate utf8mb4_bin, _latin1 0x41, _gbk 0xb2e2, _utf8mb4 0xff
select _utf8mb4 b'11111111'
select N'abc', n'abc'
select 0x, x'', b''
select 1.0e400, 1e308*10
select 99999999999999999999, 18446744073709551615, 9223372036854775808, -9223372036854775808, - 9223372036854775809
select 0.000000000000000000000000000000000000000000000000000000000000000000000000000000000000001
select date'2020-13-01'
select date '2020-01-01 1:1:1'
select time'25:61:00'
select timestamp'2020-01-01 00:00:00.1234567'
select timestamp'2020-01-01'
select date'0000-00-00', timestamp'0000-00-00 00:00:00'
select {d '2020-01-01'}, {t '10:10:10'}, {ts '2020-01-01 10:10:10'}
