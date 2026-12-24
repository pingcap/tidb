create table p2(a int, b int, d int, unique key u1(d) where b<3)
insert into p2 values(1,1,1),(2,2,2),(3,3,3)
-- expect-diff: open audit finding
select * from p2 force index(u1) where b>=2
