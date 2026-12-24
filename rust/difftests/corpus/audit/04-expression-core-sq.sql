-- expect-diff: open audit finding
create table t(id int primary key, a varchar(30), b text, fulltext index(a))
create table t2(id int primary key, a varchar(30), b text, i int)
insert into t2 values (1,'hello world','x',1),(2,'foo','hello',2)
create sequence sq
create table noseq(a int)
select nextval(nosuch)
select nextval(noseq)
-- expect-diff: open audit finding
explain select nextval(nosuch)
prepare p from 'select nextval(nosuch)'
create view vv as select nextval(nosuch)
select lastval(nosuch)
select setval(nosuch,1)
select nextval(sq),lastval(sq),nextval(sq)
-- expect-diff: open audit finding
select nextval(test.sq)
-- expect-diff: open audit finding
select nextval('sq')
select nextval(i) from t2 where 1=0
select next value for sq
select setval(sq,10),setval(sq,5),nextval(sq)
-- expect-diff: open audit finding
select fts_match_word('hello',a) from t2
-- expect-diff: open audit finding
select fts_match_word(a,'hello') from t2
-- expect-diff: open audit finding
select fts_match_word('hello',a,b) from t2
-- expect-diff: open audit finding
select fts_match_word(a,a) from t2
-- expect-diff: open audit finding
select * from t2 where fts_match_word('hello',a)
select match(a) against('hello') from t2
select id from t2 where match(a) against('hello')
select id from t2 where match(a,b) against('hello' in boolean mode)
select id from t2 where match(a,b) against('+hello -foo' in boolean mode)
select id from t2 where match(a,b) against('"hello world"' in boolean mode)
select id from t2 where match(a) against('hel*' in boolean mode)
select id from t2 where match(a) against('hello' with query expansion)
select id from t2 where match(a) against('hello' in natural language mode)
select id from t2 where match(a) against(b)
select id from t2 where match(i) against('1')
select id from t2 where match(a) against(null)
select id from t2 where match(a) against('')
select id from t2 where match(a) against('' in boolean mode)
select id from t2 where match(a) against('()' in boolean mode)
select id from t2 where match(a) against('+' in boolean mode)
select id from t2 where match(a) against('>hello <foo' in boolean mode)
select id from t2 where match(a) against('~hello' in boolean mode)
select id from t2 where match(a) against('hello foo' in boolean mode)
select id from t2 where not match(a) against('hello' in boolean mode)
-- expect-diff: open audit finding
select id from t2 where match(a) against('hello' in boolean mode)>0
select id from t2 where match(a) against('hello' in boolean mode) or id=2
select id,match(a) against('hello' in boolean mode) from t2
select id from t2 order by match(a) against('hello' in boolean mode)
select id from t2 where match(a) against('HELLO wor%d_' in boolean mode)
select id from t2 where match(t2.a) against(concat('hel','lo') in boolean mode)
explain format='brief' select id from t2 where match(a,b) against('+hello -foo "a b" c*' in boolean mode)
explain format='brief' select id from t2 where match(a) against('hello world')
show warnings
delete from t2 where match(a) against('foo' in boolean mode)
select id from t2
-- expect-diff: open audit finding
select like(1,2,3)
-- expect-diff: open audit finding
select ilike('a','A',92)
-- expect-diff: open audit finding
select div(4,2)
-- expect-diff: open audit finding
select interval()
-- expect-diff: open audit finding
select translate()
-- expect-diff: open audit finding
select version_with_update()
select setval(i,1) from t2
