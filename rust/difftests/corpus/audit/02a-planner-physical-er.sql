create table e1(id int primary key, a bigint unsigned, b int, key(a))
insert into e1 values(1,18446744073709551615,1),(2,0,2)
select id from e1 where a+1>0
select id from e1 where a-1>0
-- expect-diff: open audit finding
select sum(a+1) from e1
-- expect-diff: open audit finding
select id from e1 order by a+1 limit 1
-- expect-diff: open audit finding
select id from e1 use index(a) order by a+1 limit 1
-- expect-diff: open audit finding
select id from e1 where exp(b*1000)>0
-- expect-diff: open audit finding
select id from e1 where cast(b as char) > json_extract('{"a"','$.a')
-- expect-diff: open audit finding
select id from e1 where b regexp '('
select a+1 from e1
-- expect-diff: open audit finding
select max(a+1) from e1 group by b
