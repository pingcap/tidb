create table s(id bigint primary key, v int)
create table t(id bigint primary key, v int)
split table t between (0) and (1000000) regions 20
insert into s values (2,1),(50002,1),(100002,1),(150002,1),(200002,1),(250002,1),(300002,1),(350002,1),(400002,1),(450002,1),(500002,1),(550002,1),(600002,1),(650002,1),(700002,1),(750002,1),(800002,1),(850002,1),(900002,1),(950002,1)
set tidb_dml_type='bulk'
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
insert into t select * from s
delete from t
select count(*) from t
