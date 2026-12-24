create table t(ID int primary key, V varchar(20), D datetime, key Iv(V), key idt(D,V), key ip(v(2)))
create table c(A varchar(20), B int, C timestamp, primary key(A,B) clustered, key ic(C), unique key ub(B))
create table n(a int, b varchar(20) collate utf8mb4_general_ci, g int as (a+1), key kb(b), key kg(g), key ke((a*2)))
create table p(Id int, v varchar(10), primary key(Id) clustered, key iv(v)) partition by range(id) (partition p0 values less than (10), partition p1 values less than (100))
-- expect-diff: open audit finding
select tidb_decode_key(tidb_encode_record_key('test','t',5)) like '%"ID":5%', tidb_decode_key(tidb_encode_record_key('test','t',5)) like binary '%"id":5%'
set time_zone='+05:00'
-- expect-diff: open audit finding
select regexp_replace(tidb_decode_key(tidb_encode_record_key('test','p(p0)',5)),'[0-9]{2,}','T')
-- expect-diff: open audit finding
select regexp_replace(tidb_decode_key(tidb_encode_record_key('test','p(p1)',5)),'[0-9]{2,}','T')
-- expect-diff: open audit finding
select regexp_replace(tidb_decode_key(tidb_encode_record_key('test','p',5)),'[0-9]{2,}','T')
-- expect-diff: open audit finding
select regexp_replace(tidb_decode_key(tidb_encode_index_key('test','p(p1)','iv','z',5)),'[0-9]{2,}','T')
-- expect-diff: open audit finding
select tidb_encode_record_key('test','p(px)',5)
-- expect-diff: open audit finding
select tidb_encode_record_key('test','t(p0)',5)
select tidb_encode_record_key('test','nope',5)
select tidb_encode_record_key('nope','t',5)
-- expect-diff: open audit finding
select tidb_encode_record_key('test','t','abc')
-- expect-diff: open audit finding
select tidb_encode_record_key('test','c','abc')
-- expect-diff: open audit finding
select tidb_encode_record_key('test','c','abc',1,2)
select tidb_encode_record_key(null,'c','abc',1)
select tidb_encode_record_key('test',null,'abc',1)
-- expect-diff: open audit finding
select hex(tidb_encode_record_key('test','t',null)) is null
-- expect-diff: open audit finding
select length(tidb_encode_record_key('test','t',null))
-- expect-diff: open audit finding
select tidb_encode_index_key('test','t','nope','x',5)
-- expect-diff: open audit finding
select tidb_encode_index_key('test','t','iv','x')
select tidb_encode_index_key('test','t',null,'x',5)
-- expect-diff: open audit finding
select length(tidb_encode_index_key('test','t','iv',null,5)), length(tidb_encode_index_key('test','t','iv','x',null))
-- expect-diff: open audit finding
select right(tidb_encode_index_key('test','t','iv','0123456789012345678901234567890',5),10)
-- expect-diff: open audit finding
select right(tidb_encode_index_key('test','t','idt','bad',null,5),10)
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select right(tidb_encode_record_key('test','c','012345678901234567890123456789',5),10)
-- expect-diff: open audit finding
select right(tidb_encode_record_key('test','t',9999999999999),20)
-- expect-diff: open audit finding
select right(tidb_encode_record_key('test','t',5.6),20), right(tidb_encode_record_key('test','t','7'),20)
select tidb_decode_key('zz'), tidb_decode_key(''), tidb_decode_key(null), tidb_decode_key('7480')
show warnings
select tidb_decode_key('7480000000000F42405F728000000000000005')
select tidb_decode_key('7480000000000F42405F69800000000000000103800000000000000A')
select tidb_decode_key('7480000000000F4240')
select tidb_decode_key('7480000000000F42405F720405'),tidb_decode_key('7480000000000F42405F7203800000000000000A')
-- expect-diff: open audit finding
show warnings
select tidb_decode_key('748000000000000F5'), tidb_decode_key('7480000000000000')
show warnings
drop table t
