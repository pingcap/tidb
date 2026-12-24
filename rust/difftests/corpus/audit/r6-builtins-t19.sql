set sql_mode=''
create table j(id int primary key, s varchar(100), p varchar(40), e varchar(5), d json, r varchar(200), rj json)
insert into j(id,s,p,e,d) values(1,'"a"','$.a','|','{"a":[1,2],"b":"x|%"}'),(2,'{"a":1}','$.b','','["x%","xa"]'),(3,null,'$',null,'"q"'),(4,'\\','$[0]','\\','[[1],2]')
-- expect-diff: open audit finding
select id,json_quote(s),json_quote(p) from j
-- expect-diff: open audit finding
select json_quote('a\tb<>&\u2028\x7f'),json_quote('\0\Z\b\f'),hex(json_quote(convert(0xE280A8 using utf8mb4)))
update j set r=json_quote(s)
-- expect-diff: open audit finding
select id,r from j
select id,json_search(d,'all','x|%',e),json_search(d,'all','x\%') from j
update j set r=json_search(d,'all','x|%',e)
select id,r from j
-- expect-diff: open audit finding
select id,json_array_append(d,p,s),json_array_append(d,p,d,'$',1) from j where id<>1 or 1=1
update j set rj=json_array_append(d,p,s)
-- expect-diff: open audit finding
select id,rj from j
update j set rj=json_array_insert(d,'$[0]',s,'$[1]',d)
-- expect-diff: open audit finding
select id,rj from j
select json_array_append('{"a":1}','$.a',2,null,3),json_array_append(null,'bad',1),json_array_insert('[1]','$[0]',2,null,3)
select json_array_append('[1]','bad',null)
select json_array_append('[1]','$[1 to 2]',1)
select json_storage_size(s) from j
select json_storage_size('{"a":1'),json_storage_free('x')
select json_depth('[[[]]]'),json_depth('{}'),json_depth('{"a":{}}'),json_depth('"a"')
select json_schema_valid('{"type":"object"}','{}'),json_schema_valid('{"type":"string","maxLength":2}','"长长"'),json_schema_valid(null,'{}'),json_schema_valid('{}',null)
select json_schema_valid('{"type":"integer"}','1.0'),json_schema_valid('{"minimum":2}','1'),json_schema_valid('{"pattern":"^a"}','"ba"'),json_schema_valid('{"format":"date"}','"2024-13-01"'),json_schema_valid('{"enum":[1,"a"]}','"a"'),json_schema_valid('{"const":1}','1'),json_schema_valid('{"multipleOf":0.1}','0.3'),json_schema_valid('{"uniqueItems":true}','[1,1.0]')
select json_schema_valid('{"type":"object","required":["a"],"properties":{"a":{"type":"number"}},"additionalProperties":false}','{"a":"1"}'),json_schema_valid('{"items":{"type":"integer"}}','[1,"a"]'),json_schema_valid('{"not":{}}','1'),json_schema_valid('true','1'),json_schema_valid('false','1')
select json_schema_valid('[]','{}')
-- expect-diff: open audit finding
select json_schema_valid('{"type":"nope"}','{}')
select json_schema_valid('','{}')
select json_schema_valid('{}','')
select json_schema_valid('{"type":"object"}','{bad')
select id,json_schema_valid('{"type":"array"}',d) from j
select json_merge_patch('{"a":1}',null,'{"b":2}'),json_merge_patch('{"a":1}',null,'[1]'),json_merge_patch(null,'1'),json_merge_patch('{"a":{"b":1}}','{"a":{"b":null,"c":2}}')
select json_length('{"a":[1,2]}','$.a'),json_length('1'),json_length('{"a":1}','$.x'),json_length(null),json_length('[1]',null)
select 1 member of ('[1,2]'),'1' member of ('[1,2]'),null member of ('[1]'),'a' member of ('"a"'),true member of ('[true]'),1.0 member of ('[1]')
select json_overlaps('[1,2]','[2]'),json_overlaps('{"a":1}','{"a":1,"b":2}'),json_overlaps('1','[1]'),json_overlaps('{}','{}'),json_overlaps('[]','[]')
select cast('18446744073709551616' as json),cast('1E2' as json),cast('123456789012345678901234567890' as json),cast('0.10' as json),cast('{"a":1,"a":2}' as json),cast('"\\ud83d\\ude00"' as json)
select json_type(cast('1' as json)),json_type(cast(1.5 as json)),json_type(cast('1.0' as json)),json_type(1=1),json_type(cast(1=1 as json)),json_type(cast(x'41' as json)),json_type(cast(date'2024-01-01' as json))
prepare p1 from 'select json_extract(?,?),json_set(?,?,?),json_unquote(?),json_contains(?,?)'
set @a='{"a":[1,"x"]}',@b='$.a',@c=1.50,@n=null,@h=x'31'
execute p1 using @a,@b,@a,@b,@c,@a,@a,@a
execute p1 using @a,@n,@a,@b,@n,@n,@a,@n
execute p1 using @a,@b,@a,@b,@h,@b,@a,@a
