create table t(a int primary key,b varchar(10),c decimal(10,2), key(b))
alter table t add column d int default 3
alter table t add index idx(d)
alter table t drop index idx
alter table t drop column d
alter table t modify column c decimal(12,3)
alter table t modify column b varchar(5)
alter table t rename to t2
truncate table t2
drop table t2
