create table b(id int primary key, v varbinary(20), l varchar(20) charset latin1)
insert into b values(1,x'3132ff',null),(2,'ok','é')
create table jb(id int primary key, j json, s varchar(20))
set sql_mode=''
select id,hex(cast(v as char)) from b
-- expect-diff: open audit finding
select id,json_valid(json_array(cast(v as char))) from b
-- expect-diff: open audit finding
select id,hex(json_array(cast(v as char))) from b
-- expect-diff: open audit finding
insert into jb select id,json_array(cast(v as char)),null from b
insert into jb select id+10,json_object(cast(v as char),1),null from b
-- expect-diff: open audit finding
select id,hex(cast(j as binary)) from jb
-- expect-diff: open audit finding
select id,json_length(j) from jb
-- expect-diff: open audit finding
select id,hex(json_unquote(j->'$[0]')) from jb
select id,json_object('a',v) from b
set tidb_skip_utf8_check=1
insert into jb values(50,json_array(x'ff'),x'41ff')
-- expect-diff: open audit finding
insert into jb select id+20,json_array(s),s from jb where id=50
select id,hex(s) from jb where id=50
-- expect-diff: open audit finding
select id,hex(cast(j as binary)) from jb where id>=20
-- expect-diff: open audit finding
select id,hex(json_quote(s)),hex(json_array(s)) from jb where id=50
-- expect-diff: open audit finding
select id,hex(json_set('{}','$.a',s)) from jb where id=50
-- expect-diff: open audit finding
update jb set j=json_array(s) where id=50
-- expect-diff: open audit finding
select id,hex(cast(j as binary)) from jb where id=50
