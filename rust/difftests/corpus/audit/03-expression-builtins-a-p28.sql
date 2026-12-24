create table z(id int primary key,t time(3),v varbinary(20),s varchar(20),j json)
insert into z values(1,'10:11:12.5',x'61ff62','abc','"x"')
-- expect-diff: open audit finding
select json_schema_valid('{"$ref":"#/definitions/a","definitions":{"a":{"type":"string"}}}','1'),json_schema_valid('{"$ref":"#/nope"}','1'),json_schema_valid('{"type":"string"}','"a"')
-- expect-diff: open audit finding
select json_schema_valid('{"$ref":"#a"}','1')
set timestamp=1706666666
update z set s=year(date_add(t,interval 1 year))
-- expect-diff: open audit finding
select s from z
update z set s=cast(t as datetime)
select s from z
set timestamp=default
set sql_mode=''
@select hex(cast(v as char)),hex(cast(v as char(2))),hex(cast(v as char charset gbk)),hex(convert(v using utf8mb4)) from z
@select hex(cast(x'61ff62' as char)),hex(cast(x'61ff62' as char(2)))
update z set s=cast(v as char)
-- expect-diff: open audit finding
show warnings
select hex(s) from z
update z set s=v
-- expect-diff: open audit finding
show warnings
select hex(s) from z
set sql_mode=default
@select cast(v as char) from z
