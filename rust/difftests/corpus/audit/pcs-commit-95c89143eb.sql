create table t(a int primary key auto_increment, b int)
insert into t(b) values(1),(2)
-- expect-diff: open audit finding
alter table t force auto_increment = 0
insert into t(b) values(3)
select count(*) from t
