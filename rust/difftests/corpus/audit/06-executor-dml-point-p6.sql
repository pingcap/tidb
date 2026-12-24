create table t(id int primary key, u int unique, v varchar(10), k int, key(k), key iv(v))
insert into t values(1,1,'a',1),(2,2,'b',2),(3,3,'c',3),(4,null,'d',4)
begin
insert into t values(5,5,'e',5)
update t set v='bb',k=20 where id=2
delete from t where id=3
update t set id=40 where id=4
select * from t
select * from t where id=2
select * from t where id=3
select * from t where id=5
select * from t where id in (1,2,3,4,5,40)
select * from t where u in (1,2,3,5,9)
select * from t where u=5
select * from t where u=3
select v from t use index(iv) where v>'a' order by v desc
select k from t use index(k) where k>1 order by k
select k from t use index(k) where k>1 order by k desc limit 2
select * from t use index(k) where k>=1 order by k limit 2
select /*+ use_index_merge(t,k,iv) */ * from t where k=20 or v='a' or v='e'
select /*+ use_index_merge(t,k,iv) */ * from t where k>1 and v>'a'
select count(*),sum(k),max(v),min(id) from t
select max(k) from t
select min(k) from t where k>3
select * from t where id>1 order by id desc limit 2
select id from t where id between 2 and 5 and v like 'b%'
update t set k=k+1 where k>4
select * from t
insert into t values(3,3,'n',3)
insert into t values(3,3,'n',3)
insert into t values(4,2,'n',3)
select * from t
savepoint a
delete from t
select * from t
insert into t values(1,1,'x',1)
savepoint b
update t set v='y'
rollback to a
select * from t
rollback to b
release savepoint a
rollback to a
commit
select * from t
admin check table t
create temporary table tt(id int primary key auto_increment, u int unique, v varchar(10), key(v))
insert into tt(u,v) values(1,'a'),(2,'b')
insert into tt(u,v) values(1,'z')
insert ignore into tt(u,v) values(1,'z')
show warnings
insert into tt(u,v) values(1,'z') on duplicate key update v='zz'
replace into tt(u,v) values(2,'q')
select * from tt
begin
update tt set v='tx' where id=1
delete from tt where u=2
insert into tt values(10,10,'t')
select * from tt
select * from tt where v='tx'
select * from tt where id=10
select * from tt where id in (1,10,99)
select * from tt where u=10 for update
rollback
select * from tt
insert into tt(u,v) values(null,'after')
select * from tt
insert into tt values(100,100,'w'),(100,101,'w')
select * from tt
select tt.*,t.* from tt join t on tt.id=t.id
delete tt from tt join t on tt.id=t.id
select * from tt
update tt set id=id+1 order by id desc
select * from tt
truncate table tt
insert into tt(u) values(1)
select * from tt
drop temporary table tt
create global temporary table gt(id int primary key, v int, key(v)) on commit delete rows
insert into gt values(1,1)
select * from gt
begin
insert into gt values(1,1),(2,2)
select * from gt where v>0
select * from gt where id=1
savepoint x
delete from gt where id=1
select * from gt
rollback to x
select * from gt
commit
select * from gt
create temporary table tp(a int) partition by hash(a) partitions 2
create temporary table tfk(a int primary key, foreign key(a) references t(id))
create temporary table tx2 like t
insert into tx2 select * from t
select count(*) from tx2
select * from t for update of t
select * from t where id=1 for update nowait
select * from t where id=1 for update skip locked
select * from t where id=1 for share
select * from t where id=1 lock in share mode
select * from t where id=1 for update wait 3
select * from t where id=1 for share nowait
-- expect-diff: open audit finding
select * from t where id=1 for share skip locked
select * from t t1 join t t2 on t1.id=t2.id for update of t2
select * from t for update of zz
set tidb_enable_noop_functions=1
select * from t where id=1 lock in share mode
select * from t where id=1 for update skip locked
