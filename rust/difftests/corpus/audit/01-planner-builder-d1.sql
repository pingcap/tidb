create table gc(a int, c json, key mv((cast(c->'$[*]' as signed array))), key mc((cast(c as signed array))))
insert into gc(a,c) values(1,'[1,2]'),(2,'[2,3]'),(3,'[]')
prepare s from 'select a from gc where ? member of (c->''$[*]'')'
set @a=1
execute s using @a
set @a=2
execute s using @a
set @a=3
execute s using @a
select a from gc where 3 member of (c->'$[*]')
prepare s from 'select a from gc where json_overlaps(c->''$[*]'',?)'
set @a='[1]'
execute s using @a
set @a='[3]'
execute s using @a
prepare s from 'select a from gc where json_contains(c->''$[*]'',?)'
set @a='[1]'
execute s using @a
set @a='[3]'
execute s using @a
set @a='[2,3]'
execute s using @a
prepare s from 'select a from gc where ? member of (c)'
set @a=1
execute s using @a
set @a=3
execute s using @a
prepare s from 'select a from gc where json_contains(c,?)'
set @a='[1]'
execute s using @a
set @a='[3]'
execute s using @a
prepare s from 'select /*+ use_index_merge(gc,mv) */ a from gc where ? member of (c->''$[*]'')'
set @a=1
execute s using @a
set @a=3
execute s using @a
prepare s from 'select a from gc where (? member of (c->''$[*]'')) and a>?'
set @a=1
set @b=0
execute s using @a,@b
set @a=3
execute s using @a,@b
prepare s from 'select a from gc where (? member of (c->''$[*]'')) or (? member of (c->''$[*]''))'
set @a=1
set @b=1
execute s using @a,@b
set @a=3
execute s using @a,@b
create table k(a int primary key, b int, key(b))
insert into k values(0,1),(1,1),(2,2)
prepare s from 'delete from k where a=?'
set @a=2
execute s using @a
set @a='a'
execute s using @a
select * from k
prepare s from 'update k set b=9 where a=?'
set @a='z'
execute s using @a
set @a='1x'
execute s using @a
select * from k
delete from k where a='a'
update k set b=1 where a='1x'
update k set b=1 where a='1.5'
delete from k where b='a'
prepare s from 'select a from k where a=? for update'
set @a='z'
execute s using @a
prepare s from 'select a from k where (a,b) in ((?,?),(2,2))'
set @a=1
set @b=9
execute s using @a,@b
execute s using @a,@b
set @a='a'
execute s using @a,@b
-- expect-diff: open audit finding
select json_contains(c,'a b') from gc
-- expect-diff: open audit finding
select json_extract(c,'x') from gc
select json_contains('[1]','a b')
