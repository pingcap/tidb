-- expect-diff: open audit finding
create table t(id int primary key, a text, b varchar(100), c varchar(50) collate utf8mb4_bin, n int, fulltext index fa(a), fulltext index fb(b) with parser ngram)
create table t(id int primary key, a text, b varchar(100), c varchar(50) collate utf8mb4_bin, n int)
insert into t values(1,'hello world foo','big apple pie','xyz',1),(2,'Hello there','Apple','hello',2),(3,null,'pineapple tart','foo%bar',3),(4,'foo_bar','a\\b','',4),(5,'一二三 四','苹果派','x',5)
select id from t where match(a) against('hello')
show warnings
select id from t where match(a) against('hello' in boolean mode)
select id from t where match(a) against('+hello -there' in boolean mode)
select id from t where match(a) against('+hello +there' in boolean mode)
select id from t where match(a,b) against('hello apple')
select id from t where match(a,b) against('+hello +apple' in boolean mode)
select id from t where match(a) against('"hello world"' in boolean mode)
select id from t where match(a) against('hel*' in boolean mode)
select id from t where match(a) against('foo_bar' in boolean mode)
select id from t where match(c) against('foo%' in boolean mode)
select id from t where match(c) against('%' in boolean mode)
select id from t where match(b) against('a\\b' in boolean mode)
select id from t where match(a) against('' in boolean mode)
select id from t where match(a) against(null)
select id from t where match(a) against(null in boolean mode)
select id from t where not match(a) against('hello' in boolean mode)
select id from t where match(a) against('-hello' in boolean mode)
select id from t where match(a) against('hello -world' in boolean mode)
select id from t where match(a) against('(hello world)' in boolean mode)
select id from t where match(a) against('+(hello world) -there' in boolean mode)
select id from t where match(a) against('>hello <world' in boolean mode)
select id from t where match(a) against('~hello world' in boolean mode)
select id from t where match(a) against('hello world' with query expansion)
select id from t where match(a) against('hello world' in natural language mode)
select id from t where match(a) against('hello world' in natural language mode with query expansion)
select id, match(a) against('hello' in boolean mode) from t
select id, match(a) against('hello') s from t order by s desc
-- expect-diff: open audit finding
select id from t where match(a) against('hello' in boolean mode) > 0
-- expect-diff: open audit finding
select id from t where match(a) against('hello' in boolean mode) >= 0.5
-- expect-diff: open audit finding
select id from t where match(a) against('hello' in boolean mode) = 1
select id from t where match(a) against(b in boolean mode)
select id from t where match(n) against('1' in boolean mode)
select id from t where match(a) against(1 in boolean mode)
select id from t where match(a) against(concat('hel','lo') in boolean mode)
select id from t where match(a) against(@x in boolean mode)
select id from t where match(a) against('四' in boolean mode)
select id from t where match(a) against('+一二 四' in boolean mode)
select id from t where match(a) against('hello' in boolean mode) or id=3
select id from t where match(a) against('hello' in boolean mode) and id=1
select id from t where match(a) against('"hello' in boolean mode)
select id from t where match(a) against('hello@' in boolean mode)
select id from t where match(a) against('+' in boolean mode)
select id from t where match(a) against('"hello world" @3' in boolean mode)
select id from t where match(a) against('hello,there' in boolean mode)
select id from t where match(a) against('+hello* +"there"' in boolean mode)
select id from t where match(a) against('+hello -' in boolean mode)
select id from t where match(a) against('--hello' in boolean mode)
select id from t where match(a) against('+-hello' in boolean mode)
select id from t where match(a) against(repeat('a ',100) in boolean mode)
select id from t where match(upper(a)) against('hello' in boolean mode)
select id from t having match(a) against('hello' in boolean mode)
select count(*) from t group by match(a) against('hello' in boolean mode)
select id from t order by match(a) against('hello' in boolean mode)
explain select id from t where match(a) against('+hello -there w*' in boolean mode)
explain select id from t where match(a,c) against('hello there' in boolean mode)
prepare p from 'select id from t where match(a) against(? in boolean mode)'
set @a='hello',@b='foo',@n=null
execute p using @a
execute p using @b
execute p using @n
-- expect-diff: open audit finding
select fts_match_word('hello',a) from t
-- expect-diff: open audit finding
select fts_match_word('hello',a,b) from t
-- expect-diff: open audit finding
select id from t where fts_match_word('hello',a)
select match_against('a',a) from t
select id from t where fts_match_prefix('hello',a)
select id from t where fts_match_phrase('hello',a)
-- expect-diff: open audit finding
select id from t where fts_match_word('hello',a with parser standard)
update t set n=9 where match(a) against('hello' in boolean mode)
select n from t
create view v as select id from t where match(a) against('hello' in boolean mode)
select * from v
show create view v
