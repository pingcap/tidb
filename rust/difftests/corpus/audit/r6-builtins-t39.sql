-- expect-diff: open audit finding
show builtins
create table n(id int primary key,s varchar(20),v varbinary(10),l varchar(10) collate utf8mb4_general_ci)
insert into n values(1,'a',x'ff41','aB'),(2,'b',x'41ff','é')
select get_lock('a',-1),release_lock('a')
select get_lock('',1)
select get_lock(repeat('a',65),1)
select get_lock(null,1)
select get_lock('a',null)
select get_lock('a',1.5),get_lock('A',1),release_lock('a'),release_lock('a'),release_lock('a')
select get_lock('中文',4000),release_all_locks(),release_all_locks()
select is_used_lock(null)
select is_free_lock(null)
select release_lock(null)
select is_free_lock(''),is_used_lock('')
select release_lock(repeat('x',70))
select get_lock(v,0) from n
select locate(x'ff',v),instr(v,x'41'),position(x'41' in v) from n
select locate(cast(v as char),l) from n
select json_quote(v) from n
select json_quote(s),json_search('["a","b"]','one',s) from n
select json_search('["a","b"]','one',v) from n
select inet_aton('1.2.3'),inet_aton('1.2.3.'),inet_aton('.1'),inet_aton(''),inet_aton('256.1.1.1'),inet_aton('1.2.3.4.5'),inet_aton('1..2'),inet_aton('1'),inet_aton('1.2')
select inet_ntoa(-1),inet_ntoa(4294967296),inet_ntoa(1),inet_ntoa(4294967295),inet_ntoa('167773449'),inet_ntoa(null)
select hex(inet6_aton('::1')),hex(inet6_aton('1.2.3.4')),hex(inet6_aton('::ffff:1.2.3.4')),hex(inet6_aton('fe80::1%eth0')),hex(inet6_aton('')),hex(inet6_aton('1.2.3')),hex(inet6_aton('01.2.3.4')),hex(inet6_aton('1:2:3:4:5:6:7::')),hex(inet6_aton(':::'))
select inet6_ntoa(x'01020304'),inet6_ntoa(x'00000000000000000000ffff01020304'),inet6_ntoa(x'01'),inet6_ntoa('abcd'),inet6_ntoa(repeat(x'00',16)),inet6_ntoa(repeat(x'01',16)),inet6_ntoa(null)
select is_ipv4('1.2.3.4'),is_ipv4('01.2.3.4'),is_ipv4('1.2.3'),is_ipv4('1.2.3.4 '),is_ipv6('::1'),is_ipv6('::1.2.3.4'),is_ipv6('1.2.3.4'),is_ipv6('::1%1'),is_ipv4(null),is_ipv6(null)
select is_ipv4_compat(inet6_aton('::1.2.3.4')),is_ipv4_mapped(inet6_aton('::ffff:1.2.3.4')),is_ipv4_compat('a'),is_ipv4_mapped(null),is_ipv4_compat(inet6_aton('::1')),is_ipv4_compat(inet6_aton('::'))
select any_value(s),name_const('x',1),name_const('y',-1.5e0),name_const('z','q') from n where id=1
select name_const('x',s) from n
select vitess_hash(1),vitess_hash(-1),vitess_hash(null),vitess_hash('30375298039'),vitess_hash(1123)
select tidb_shard(1),tidb_shard(-1),tidb_shard(null),tidb_shard(12373743746)
select tidb_parse_tso(443852055297916932),tidb_parse_tso(0),tidb_parse_tso(-1),tidb_parse_tso(null),tidb_parse_tso_logical(443852055297916932),tidb_parse_tso_logical(0),tidb_parse_tso_logical(null)
select format_bytes(0),format_bytes(1023),format_bytes(1024),format_bytes(-1500),format_bytes(1e30),format_bytes(null),format_bytes('1048576'),format_nano_time(1),format_nano_time(1234567),format_nano_time(-1e12),format_nano_time(1e18),format_nano_time(null),format_nano_time(1e30)
select last_insert_id(5),last_insert_id(),last_insert_id(null)
select last_insert_id()
select last_insert_id(-1)
select found_rows(),row_count()
select tidb_decode_key('74800000000000003f5f7280000000000000fa'),tidb_decode_key('x'),tidb_decode_key(null),tidb_decode_key('7480000000000000ff'),tidb_decode_key('74800000000000019B5F698000000000000001015257303100000000FB013736383232313130FF3900000000000000F8010000000000000000F7')
select tidb_decode_binary_plan('x'),tidb_decode_binary_plan('')
select tidb_decode_plan('x'),tidb_decode_plan('')
select tidb_encode_sql_digest('select 1'),tidb_encode_sql_digest(null),tidb_encode_sql_digest(''),tidb_encode_sql_digest('sel x y')
-- expect-diff: open audit finding
select tidb_decode_sql_digests('["a"]'),tidb_decode_sql_digests('x'),tidb_decode_sql_digests(null),tidb_decode_sql_digests('[]')
-- expect-diff: open audit finding
select tidb_decode_sql_digests('["e6f07d43b5c21db0fbb9a31feac2dc599787763393dd5acbfad80e247eb02ad5",null,1]',3)
select tidb_encode_record_key(database(),'n',1),tidb_encode_record_key(database(),'nope',1)
select tidb_encode_index_key(database(),'n','nope',1,1)
select tidb_mvcc_info('x')
select tidb_mvcc_info(null)
select tidb_bounded_staleness('2020-01-01 00:00:00','2020-01-02 00:00:00'),tidb_bounded_staleness('x','y')
select tidb_bounded_staleness('2020-01-03','2020-01-02')
select interval(5,1,10),interval(null,1),interval(1,null,2),interval(5.5,5,5.5,6),interval('5',1,'9'),interval(18446744073709551615,1),interval(-1,18446744073709551615)
select strcmp(v,'A'),strcmp(s,'A'),strcmp(null,1) from n
select @a:=1,@a+1,@b,@A
select set_var is null from (select @q:=null set_var) t
select values(id) from n
insert into n values(1,'z','','') on duplicate key update s=concat(s,values(s),ifnull(values(v),'n'))
select s from n where id=1
select 1 in (1,null),2 in (1,null),null in (1),(1,2) in ((1,2)),'a' in (0),bit_count(-1),bit_count('5x'),bit_count(null),bit_count(1.5)
select masking_policy_x()
select grouping(1)
select validate_password_strength('abc'),validate_password_strength('Abcd1234!x'),validate_password_strength(null)
select load_file('/etc/none')
select master_pos_wait('a',1)
select release_all_locks(1)
