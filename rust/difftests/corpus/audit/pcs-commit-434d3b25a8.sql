create table p(id int primary key, a int, j json, key idx((cast(j->'$' as signed array))) where a>1)
insert into p values(1,1,'[1,2]'),(2,2,'[3,4]')
-- expect-diff: open audit finding
admin check table p
create table q(id int primary key, a int, b int, key idx(b) where a>1)
insert into q values(1,1,1),(2,2,2)
admin check table q
