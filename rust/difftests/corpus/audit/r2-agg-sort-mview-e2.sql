create table q(vb varbinary(20))
insert into q values (x'ff'),('a'),('a ')
select hex(cast(vb as char)) from q
select hex(cast(max(vb) as char)) from q
select hex(cast(x as char)) from (select max(vb) x from q group by vb) z
select hex(cast(x as char)), x is null from (select /*+ hash_agg() */ max(vb) x from q) z
-- expect-diff: open audit finding
show warnings
