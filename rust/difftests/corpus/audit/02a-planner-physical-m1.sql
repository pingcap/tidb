create table t(a int primary key,b int,c varchar(20),key kb(b))
create table u(a int primary key,b int,c varchar(20),key kb(b))
insert into t values(1,1,"a"),(2,2,"b"),(3,3,"c")
insert into u values(1,1,"a"),(2,2,"b"),(3,3,"c")
analyze table t,u
alter table t set hypo tiflash replica 1
alter table u set hypo tiflash replica 1
set tidb_allow_mpp=1
-- expect-diff: open audit finding
explain format='brief' select /*+ shuffle_join(t,u) */ * from t join u on t.b=u.b
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ broadcast_join(t,u) */ * from t join u on t.b=u.b
-- expect-diff: open audit finding
show warnings
set tidb_enforce_mpp=1
explain format='brief' select * from t join u on t.b=u.b
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ shuffle_join(t,u) */ * from t join u on t.b=u.b
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ broadcast_join(t,u) */ * from t join u on t.b=u.b
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ inl_join(u) */ * from t join u on t.b=u.b
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ shuffle_join(t,u) merge_join(t) */ * from t join u on t.b=u.b
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ read_from_storage(tikv[t]) shuffle_join(t,u) */ * from t join u on t.b=u.b
show warnings
