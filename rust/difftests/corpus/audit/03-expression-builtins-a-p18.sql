create table e(id int primary key, s varchar(20), n int)
insert into e values(1,'abc',1),(2,'{',2)
explain select json_type(s) from e
-- expect-diff: open audit finding
select json_type(s) from e
-- expect-diff: open audit finding
select id from e where json_type(s)='x'
select json_type(s) from (select s from e limit 5) x
-- expect-diff: open audit finding
select sum(json_length(s)) from e
-- expect-diff: open audit finding
select id from e where exp(n*10000)>1
-- expect-diff: open audit finding
select id from e where regexp_like(s,'(')
