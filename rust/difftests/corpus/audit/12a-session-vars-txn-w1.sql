create table t(id int primary key, v int, k int, key(k))
insert into t values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8),(9,9,9),(10,10,10)
-- expect-diff: open audit finding
batch on id limit 3 update t set v=v+1
-- expect-diff: open audit finding
select * from t order by id
-- expect-diff: open audit finding
batch limit 4 delete from t where id>8
-- expect-diff: open audit finding
batch on v limit 4 update t set k=k+1 where id<5
-- expect-diff: open audit finding
batch on id limit 2 dry run update t set v=v+1
-- expect-diff: open audit finding
batch on id limit 2 dry run query update t set v=v+1
-- expect-diff: open audit finding
batch on id limit 0 update t set v=1
-- expect-diff: open audit finding
batch on nosuch limit 2 update t set v=1
-- expect-diff: open audit finding
batch on id limit 2 insert into t select id+100,v,k from t
-- expect-diff: open audit finding
batch on id limit 2 replace into t select id+100,v,k from t
-- expect-diff: open audit finding
batch on id limit 2 insert into t select id+100,v,k from t on duplicate key update v=0
-- expect-diff: open audit finding
batch on id limit 2 update t set id=id+1000
-- expect-diff: open audit finding
batch on k limit 2 update t set k=k+1
batch on id limit 2 select * from t
-- expect-diff: open audit finding
batch on id limit 2 delete from t order by id
-- expect-diff: open audit finding
batch on id limit 2 delete from t limit 3
-- expect-diff: open audit finding
batch on id limit 2 delete t from t join t t2 on t.id=t2.id
-- expect-diff: open audit finding
batch on t.id limit 2 update t join t t2 on t.id=t2.id set t.v=t2.v+100
-- expect-diff: open audit finding
batch on test.t.id limit 2 update t set v=1
begin
-- expect-diff: open audit finding
batch on id limit 2 update t set v=9
commit
set autocommit=0
-- expect-diff: open audit finding
batch on id limit 2 update t set v=9
set autocommit=1
set tidb_snapshot=now()
-- expect-diff: open audit finding
batch on id limit 2 update t set v=9
set tidb_snapshot=''
set sql_safe_updates=1
-- expect-diff: open audit finding
batch on id limit 2 update t set v=9
set sql_safe_updates=0
-- expect-diff: open audit finding
batch on id limit 2 update t set v=v/0
-- expect-diff: open audit finding
select * from t order by id
explain batch on id limit 2 update t set v=9
prepare p from 'batch on id limit 2 update t set v=?'
create table tk(a varchar(10), b int, primary key(a) clustered)
insert into tk values ('a',1),('b',2),('c',3),('d',4)
-- expect-diff: open audit finding
batch limit 2 update tk set b=b+1
-- expect-diff: open audit finding
batch on a limit 3 dry run delete from tk
create table tn(a int, b int)
insert into tn values (1,1),(null,2),(3,3)
-- expect-diff: open audit finding
batch limit 2 update tn set b=b+1
-- expect-diff: open audit finding
batch on a limit 1 update tn set b=b+1
-- expect-diff: open audit finding
batch on _tidb_rowid limit 1 dry run delete from tn
-- expect-diff: open audit finding
select * from tn order by b
create table tp(a int, b int, primary key(a,b)) partition by hash(a) partitions 3
insert into tp values (1,1),(2,2),(3,3)
-- expect-diff: open audit finding
batch on a limit 1 delete from tp where b<3
-- expect-diff: open audit finding
batch limit 1 delete from tp
-- expect-diff: open audit finding
select * from tp
set tidb_dml_type='bulk'
insert into t select id+500,v,k from t
update t set v=3 where id>500
delete from t where id>500
insert into t values (1,1,1)
insert ignore into t values (1,1,1),(77,7,7)
replace into t values (77,8,8)
begin
insert into t values (78,8,8)
rollback
begin
insert into t values (78,8,8)
commit
-- expect-diff: open audit finding
select * from t order by id
set tidb_dml_type='bulky'
set tidb_dml_type='standard'
select @@tidb_dml_type
