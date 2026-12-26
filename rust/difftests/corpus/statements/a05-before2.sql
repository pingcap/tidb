create table v(id int primary key,v vector(2), v0 vector)
insert into v values(1,'[1,2]','[1]'),(2,'[3,4]','[2]'),(3,null,null)
create table t(id int,i int,bi bigint,u bigint unsigned,ti tinyint,tm time,j json,dc decimal(10,2),db double,vv vector,s varchar(100),bt bit(8),yr year)
insert ignore into t(id,vv) select 1,3
insert ignore into t(id,vv) values(1,3)
insert into t(id,vv) values(1,3)
insert into t(id,vv) values(1,1.5)
insert into t(id,vv) values(1,1e0)
insert into t(id,vv) values(1,cast('1' as json))
insert into t(id,vv) values(1,x'41')
insert into t(id,vv) values(1,b'1')
insert into t(id,vv) values(1,date'2020-01-01')
insert into t(id,vv) values(1,time'10:10:10')
insert into t(id,vv) values(1,cast(1 as unsigned))
insert into t(id,vv) values(1,cast(1 as float))
insert into t(id,tm) values(1,x'00')
insert into t(id,tm) values(1,b'1')
insert into t(id,tm) select 2,v from v where id=1
insert into t(id,tm) select 2,j from t
insert into t(id,tm) values(1,cast('1' as json))
insert into t(id,tm) values(1,cast('"10:10:10"' as json))
insert into t(id,bt) values(5,b'1')
insert into t(id,tm) select 6,bt from t where id=5
insert ignore into t(id,tm) values(1,x'00')
insert ignore into t(id,tm) select 6,bt from t where id=5
create table en(e enum('10:10:10','b'),st set('1','2'))
insert into en values(1,1)
insert into t(id,tm) select 7,e from en
insert into t(id,tm) select 7,st from en
insert into t(id,i) select 2,v from v where id=1
insert into t(id,bi) select 2,v from v where id=1
insert into t(id,u) select 2,v from v where id=1
insert into t(id,ti) select 2,v from v where id=1
insert ignore into t(id,i) select 12,v from v where id=1
insert ignore into t(id,u) select 13,v from v where id=1
insert ignore into t(id,ti) select 13,v from v where id=1
insert ignore into t(id,bt) select 13,v from v where id=1
select id,i,bi,u,ti,tm,bt+0 from t order by id,i
update t set i=(select v from v where id=1) where id=5
insert ignore into t(id,vv) values(14,cast('1' as json))
create table b(id int,s varbinary(10),v varchar(10) character set binary)
insert into b values(1,x'41ff',x'3132FF')
set sql_mode=''
set tidb_skip_utf8_check=1
create table jb(id int,j json,x json)
insert into jb values(1,null,null)
update jb,b set j=json_array(b.s)
select * from jb
select hex(cast(j as binary)) from jb
insert into jb select id,json_array(cast(v as char)),null from b
select * from jb
select id,json_unquote(json_extract(j,'$[0]')) from jb
select id,hex(json_unquote(json_extract(j,'$[0]'))) from jb
select id,json_length(j),json_type(j),json_extract(j,'$[0]') from jb
select id,json_quote(cast(v as char)) from b
select json_object(cast(v as char),1) from b
select j=j,count(*) from jb group by j=j
select distinct j from jb
select json_pretty(j) from jb
select json_contains(j,j) from jb
select json_search(j,'one','A%') from jb
select json_array_append(j,'$',1) from jb
select concat(j,'a') from jb
select json_array(cast(v as char)) from b
select json_storage_size(j) from jb
select json_arrayagg(cast(v as char)) from b
create table s(id int,s varchar(10))
insert into s values(1,x'41ff')
select hex(s) from s
update jb set j=json_array((select s from s))
select hex(cast(j as binary)) from jb
select cast(s as json) from s
select json_valid(s) from s
insert into jb(id,j) select 5,json_object('a',s,s,1) from s
select * from jb where id=5
select json_keys(j) from jb where id=5
set tidb_skip_utf8_check=0
insert into jb select 6,json_array(cast(v as char)),null from b
select * from jb where id=6
set sql_mode=default
insert into jb select 7,json_array(cast(v as char)),null from b
create table jt(id int primary key,j json)
insert into jt values(1,'[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]')
insert ignore into jt values(1,'[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]')
insert into jt values(2,'1')
update jt set j='[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]'
insert into jt values(3,'[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]')
select cast('[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]' as json)
select cast('  ' as json)
insert into jt values(9,'  ')
delete from jt where id=9
select cast('' as json)
insert into jt values(9,'')
delete from jt where id=9
select cast('1e400' as json)
insert into jt values(9,'1e400')
delete from jt where id=9
select cast('-1e400' as json)
insert into jt values(9,'-1e400')
delete from jt where id=9
select cast('[1e400]' as json)
insert into jt values(9,'[1e400]')
delete from jt where id=9
select cast('{"a":1e400}' as json)
insert into jt values(9,'{"a":1e400}')
delete from jt where id=9
select cast('1 2' as json)
insert into jt values(9,'1 2')
delete from jt where id=9
select cast('{' as json)
insert into jt values(9,'{')
delete from jt where id=9
select cast('[1,]' as json)
insert into jt values(9,'[1,]')
delete from jt where id=9
select cast('\t' as json)
insert into jt values(9,'\t')
delete from jt where id=9
select cast('1e-400' as json)
insert into jt values(9,'1e-400')
delete from jt where id=9
select cast('123456789012345678901234567890' as json)
insert into jt values(9,'123456789012345678901234567890')
delete from jt where id=9
select cast('nul' as json)
insert into jt values(9,'nul')
delete from jt where id=9
select cast('"a' as json)
insert into jt values(9,'"a')
delete from jt where id=9
select cast('[1 2]' as json)
insert into jt values(9,'[1 2]')
delete from jt where id=9
select cast('{"a"}' as json)
insert into jt values(9,'{"a"}')
delete from jt where id=9
select cast('{a:1}' as json)
insert into jt values(9,'{a:1}')
delete from jt where id=9
select cast('"\\x"' as json)
insert into jt values(9,'"\\x"')
delete from jt where id=9
select cast('01' as json)
insert into jt values(9,'01')
delete from jt where id=9
select cast('1.' as json)
insert into jt values(9,'1.')
delete from jt where id=9
select cast('-' as json)
insert into jt values(9,'-')
delete from jt where id=9
select cast('a' as json)
insert into jt values(9,'a')
delete from jt where id=9
select cast('[1' as json)
insert into jt values(9,'[1')
delete from jt where id=9
select cast('{"a":1' as json)
insert into jt values(9,'{"a":1')
delete from jt where id=9
select cast('"\\ud800"' as json)
insert into jt values(9,'"\\ud800"')
delete from jt where id=9
select cast('[1e400' as json)
insert into jt values(9,'[1e400')
delete from jt where id=9
select cast('1e400 x' as json)
insert into jt values(9,'1e400 x')
delete from jt where id=9
create table s1(id int,k int,vec vector(2))
insert into s1 values(1,1,'[1,2]'),(2,1,'[3,4]'),(3,2,null)
~select x.id,x.vec,y.vec from s1 x join s1 y on x.k=y.k
~select x.id,x.vec,y.vec from s1 x left join s1 y on x.k=y.k and y.id>1
~select x.id,x.vec,y.vec from s1 x join s1 y on x.k=y.k and vec_l2_distance(x.vec,y.vec)<1
~with c as (select * from s1) select a.vec,b.vec from c a join c b on a.k=b.k
~select x.id from s1 x join s1 y on x.vec=y.vec
~select id from s1 where vec in (select vec from s1)
~select /*+ hash_join(x,y) */ x.id from s1 x join s1 y on x.k=y.vec
~select /*+ hash_join(x,y) */ x.id from s1 x join s1 y on x.vec=y.vec
~select id from s1 where vec not in (select vec from s1)
set tidb_hash_join_version=legacy
~select /*+ hash_join(x,y) */ x.id from s1 x join s1 y on x.vec=y.vec
~select id from s1 where vec in (select vec from s1)
set tidb_hash_join_version=optimized
select unix_timestamp(vec) from s1
select hex(vec) from s1
select hex(cast('[1]' as vector))
select from_unixtime(vec) from s1
select count(*) from s1 group by vec
select timestamp(vec) from s1
select cast(vec as signed) from s1
select cast(vec as datetime) from s1
select year(vec) from s1
select convert_tz(vec,'+00:00','+01:00') from s1
select cast(8390000 as time)
select cast(-8390000 as time)
select cast(8390000.5 as time)
select cast('8390000' as time)
select cast(9999999999 as time)
select cast(10000000000 as time)
select cast(8386060 as time)
select cast(101 as time), cast(170 as time)
select cast('--5' as unsigned)
select cast('-1.5e-3' as unsigned)
select cast('-5' as unsigned)
select cast('-5a' as unsigned)
select cast('-' as unsigned)
select cast('-0' as unsigned)
select cast('5a' as unsigned)
select cast('-99999999999999999999' as unsigned)
select cast('99999999999999999999' as unsigned)
select cast(' -5 ' as unsigned)
select cast('-a' as unsigned)
select cast('--5' as signed)
select cast('--5' as decimal)
select cast('-5a' as decimal)
select cast('--5' as double)
select cast('+-5' as decimal)
select cast('-a' as decimal)
select cast('--5a' as decimal)
select cast('---5' as decimal)
select cast('  --5' as decimal)
select cast('++5' as decimal)
select cast('--' as decimal)
select cast('a' as decimal)
select cast('20201010+0800' as datetime)
select '--5'+cast(1 as decimal)
create table ti(tm time)
insert into ti values(8390000)
insert ignore into ti values(8390000)
select * from ti
select time(8390000)
select hour(8390000)
select sec_to_time(8390000)
