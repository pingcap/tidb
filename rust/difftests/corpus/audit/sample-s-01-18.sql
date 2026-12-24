create table t1(a int)
create table t2(a int)
insert into t1 values(1)
-- expect-diff: open audit finding
select * from {oj t1 left join t2 on t1.a=t2.a}
