create table z(id int primary key auto_increment,v varbinary(16),s varchar(80))
insert into z(v) values(x'20010db8000000000001000000000001'),(x'00000000000000000000ffff01020304'),(x'7f000001'),(x'ff')
select inet6_ntoa(v),is_ipv4_mapped(v),is_ipv4_compat(v) from z order by id
update z set s=inet6_ntoa(v)
select s from z order by id
update z set s=is_ipv4_mapped(v)
select s from z order by id
select inet6_ntoa(x'ff020304'),inet6_ntoa(0x7f000001),inet6_ntoa(cast(x'ff020304' as binary)),hex(inet6_aton(inet6_ntoa(x'ff020304'))),is_ipv4_mapped(cast(x'00000000000000000000ffff01020304' as binary)),is_ipv4_mapped(unhex('00000000000000000000ffff01020304'))
select x'ff' rlike x'ff'
select json_array(x'ff'),json_object('a',x'ff'),json_type(cast(x'ff' as json)),cast(x'ff' as signed),cast(x'ff' as decimal),cast(x'ff' as double),hex(cast(x'ff' as binary(3)))
select cast(x'ff' as char)
select convert(x'ff' using utf8mb4)
select hex(convert(x'ff' using latin1)),hex(convert(x'c4e3' using gbk)),convert(x'd6d0' using gbk)
create sequence sq
select nextval(sq),lastval(sq),setval(sq,10),nextval(sq)
select last_insert_id(5),last_insert_id()
select last_insert_id()
select last_insert_id(-1),last_insert_id('7x')
select last_insert_id()
insert into z(s) values('a')
select last_insert_id()>0,row_count()
update z set s='q' where id<3
select row_count(),found_rows()
select id from z limit 2
select found_rows(),row_count()
update z set id=last_insert_id(id+100) where id=1
select last_insert_id()
@select tidb_decode_plan('x'),tidb_decode_plan(null)
@select tidb_decode_plan(''),tidb_decode_binary_plan(''),tidb_decode_binary_plan('x'),tidb_decode_binary_plan(null)
@select tidb_decode_key('74800000000000003f5f7280000000000000ff'),tidb_decode_key('zz'),tidb_decode_key(''),tidb_decode_key('7480000000000000ff')
@select tidb_decode_sql_digests('x'),tidb_decode_sql_digests('[1,null]'),tidb_decode_sql_digests(null),tidb_decode_sql_digests('{}'),tidb_decode_sql_digests('')
select tidb_mvcc_info('zz')
select tidb_mvcc_info('74800000000000ffff5f72ffffff')
select format_bytes(-1),format_bytes(1023),format_bytes(1024),format_bytes(1e20),format_bytes(1.5e300),format_bytes(null),format_bytes(-5000),format_nano_time(1),format_nano_time(1e3),format_nano_time(-1e10),format_nano_time(1e30),format_nano_time(null),format_bytes('1x')
