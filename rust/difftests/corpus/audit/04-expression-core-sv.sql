create table t(id int primary key, d date, s varchar(100), x decimal(20,6), r double)
insert into t values(1,'2008-02-20','abc',1.5,1.25),(2,'2020-12-31','def',2.25,1e17),(3,'2000-01-01','ghi',7,-1e17)
set timestamp=1700000000.654321
set tidb_sysdate_is_now=1
set tidb_sysdate_is_now=0
set timestamp=0.5
set timestamp=default
set default_week_format=3
select week(d),week(d,0),weekofyear(d),yearweek(d) from t
set default_week_format=7
select week(d) from t
set default_week_format=0
set div_precision_increment=0
select x/3,1/3,avg(x),x/id from t group by id order by id
set div_precision_increment=30
select x/3,1/3,avg(x),x/id from t group by id order by id
select sum(x)/3, avg(id) from t
set div_precision_increment=4
set block_encryption_mode='aes-256-cbc'
select hex(aes_encrypt('a','k','1234567890123456')),aes_encrypt('a','k')
select hex(aes_encrypt('a','k','123'))
set block_encryption_mode='aes-128-ofb'
select hex(aes_encrypt(s,'k','1234567890123456')),aes_decrypt(aes_encrypt(s,'k','1234567890123456'),'k','1234567890123456') from t
set block_encryption_mode='aes-192-cfb'
select hex(aes_encrypt(s,'kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk','1234567890123456zz')) from t
set block_encryption_mode='aes-256-ecb'
select hex(aes_encrypt(s,s,'1234567890123456zz')), hex(aes_encrypt('','')), hex(aes_encrypt(null,'a')), hex(aes_encrypt('0123456789abcdef','a')), aes_decrypt('zz','a'), aes_decrypt(unhex('00'),'a') from t
show warnings
set block_encryption_mode='aes-111-ecb'
set block_encryption_mode=default
show warnings
set group_concat_max_len=5
select group_concat(s) from t
show warnings
set group_concat_max_len=default
set windowing_use_high_precision=off
-- expect-diff: open audit finding
select id,sum(r) over (order by id rows between 1 preceding and current row) from t
set windowing_use_high_precision=on
-- expect-diff: open audit finding
select id,sum(r) over (order by id rows between 1 preceding and current row) from t
select repeat('a',67108865) is null, space(67108865) is null, lpad('a',67108865,'b') is null, rpad('a',67108865,'b') is null
show warnings
select sql_calc_found_rows * from t limit 1
select found_rows()
set tidb_enable_noop_functions=on
select sql_calc_found_rows id from t limit 1
select found_rows()
select release_all_locks()
set tidb_enable_noop_functions=off
select row_count()
update t set s='q' where id<3
select row_count()
select row_count()
create sequence sq
select nextval(sq),nextval(sq),lastval(sq),setval(sq,10),nextval(sq)
select nextval(sq) from t
select setval(sq,5),setval(sq,20),lastval(sq)
select nextval(sq),lastval(sq) from t
set character_set_connection=gbk
select charset('a'),collation('a'),collation(cast('a' as char)),collation(concat(1)),charset(user()) is not null
set names utf8mb4 collate utf8mb4_unicode_ci
select 'a'='A', 'a'='a ', collation(1), collation(concat(1,2)), 'a' in ('A'), nullif('a','A')
set default_collation_for_utf8mb4=utf8mb4_0900_ai_ci
select collation(_utf8mb4'a'), collation(convert('a' using utf8mb4)), collation(cast('a' as char charset utf8mb4)), _utf8mb4'a'=_utf8mb4'A', _utf8mb4'a'=_utf8mb4'a '
create table c1(a varchar(10) charset utf8mb4)
show create table c1
select collation(char(65 using utf8mb4))
