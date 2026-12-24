create table c(a char(5),b binary(5))
insert into c values('ab','ab')
set sql_mode='PAD_CHAR_TO_FULL_LENGTH'
select concat(a,'|'),length(a),concat(b,'|'),a='ab',char_length(a),hex(a),md5(a),a like 'ab',json_quote(a),cast(a as char(3)) from c
insert into c select concat(a,''),b from c
select hex(a) from c where a='ab'
set sql_mode=default
select concat(a,'|'),length(a),hex(b),b='ab',length(b),b like 'ab%',a like 'ab' from c
-- expect-diff: open audit finding
select version_with_update()
select version_with_updates()
