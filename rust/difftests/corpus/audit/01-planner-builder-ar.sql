set @@tidb_allow_remove_auto_inc=1
-- expect-diff: open audit finding
create table t(id bigint primary key auto_increment, payload varchar(10)) auto_id_cache 1
-- expect-diff: open audit finding
insert into t(payload) values('old')
-- expect-diff: open audit finding
alter table t modify column id bigint auto_random(1)
-- expect-diff: open audit finding
insert into t(payload) values('new')
-- expect-diff: open audit finding
insert into t(payload) values('new2')
-- expect-diff: open audit finding
select id&0xffff,payload from t
-- expect-diff: open audit finding
show create table t
