set time_zone='America/New_York'
create table r(a varchar(10))
insert into r values('t1')
-- expect-diff: open audit finding
select * from r where a regexp '['
-- expect-diff: open audit finding
select * from r where a like x'74ff'
-- expect-diff: open audit finding
select * from information_schema.schemata where schema_name regexp '['
select * from information_schema.schemata where cast(schema_name as signed)+9223372036854775807+9223372036854775807>0
select json_extract(a,'$') from r
