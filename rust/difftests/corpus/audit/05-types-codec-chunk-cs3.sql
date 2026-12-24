select _utf8mb4 x'41' + 0, _utf8mb4 0x41 | 0, -_utf8mb4 0x41, _utf8 x'41'+0, _latin1 x'41'+0, _binary x'41'+0
select cast(_utf8mb4 x'41' as signed), cast(_utf8mb4 x'3132' as signed), cast(_utf8mb4 x'3132' as decimal(5,1)), cast(_utf8mb4 x'3132' as double)
select _utf8mb4 x'3132' = 12, _utf8mb4 x'3132' > 100, _utf8mb4 x'3132' = '12'
select collation(_utf8mb4 b'01000001'), collation(_utf8mb4 x'41'), charset(_utf8mb4 b'01000001'), collation(_utf8 x'41'), collation(_binary b'1'), collation(_binary x'41')
select _utf8mb4 b'01000001' = 'a' collate utf8mb4_general_ci
select char_length(_utf8mb4 b'111001001011100010101101'), char_length(_utf8mb4 x'E4B8AD'), char_length(_utf8 x'E4B8AD'), char_length(_gbk x'D6D0')
select _utf8mb4 b'11111111'
select hex(left(_utf8mb4 b'111001001011100010101101',1))
create table t(a int, b varchar(10), d date, f float, bt bit(16), j json)
insert into t(a) values(_utf8mb4 x'41')
insert into t(a) values(_utf8mb4 x'3132')
insert into t(f) values(_utf8mb4 x'3132')
insert into t(bt) values(_utf8mb4 x'3132')
insert into t(j) values(_utf8mb4 x'3132')
insert into t(b) values(_utf8mb4 b'111001001011100010101101')
select * from t
create view v as select _utf8mb4 x'41' a, _utf8mb4 b'01000001' b, _binary b'1' c, _latin1 x'41' d, _binary x'41' e
-- expect-diff: open audit finding
show create view v
select * from v
select _utf8mb4 '', _utf8mb4 x'', _utf8mb4 0x
select a from t where a = _utf8mb4 x'41'
select a from t where a in (_utf8mb4 x'41', 5)
