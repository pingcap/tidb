create table k(id int, v bigint, i int)
insert into k values(1,9223372036854775807,0)
-- expect-diff: open audit finding
update k set i=hour(v)
