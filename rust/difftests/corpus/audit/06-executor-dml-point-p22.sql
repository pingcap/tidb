set tidb_partition_prune_mode='static'
create table p(id int, a int, b varchar(10), key ia(a), primary key(id) nonclustered) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than maxvalue)
insert into p values(1,1,'a'),(2,2,'b'),(11,1,'c'),(12,3,'d'),(21,1,'e'),(22,4,'f')
begin
insert into p values(3,1,'g'),(13,1,'h'),(23,5,'i')
delete from p where id=11
update p set a=9 where id=22
select * from p
select * from p where a=1
select a from p use index(ia) where a>1 order by a
select /*+ use_index_merge(p) */ * from p where a=1 or id=22
select * from p where a>0 order by a,id limit 3,2
select count(*) from p
select * from p where id in (3,13,23,2)
select * from p where id=13 for update
select t1.id,t2.id from p t1 join p t2 on t1.a=t2.a
select /*+ inl_join(t2) */ t1.id,t2.id from p t1 join p t2 on t1.a=t2.a
select max(a),min(a) from p
update p set b='z' where a=1
select * from p
rollback
create table h(id int primary key, a int, key(a)) partition by hash(id) partitions 3
insert into h values(1,1),(2,2),(3,3),(4,4)
begin
insert into h values(5,5),(6,6)
select * from h where a>2 order by a desc limit 2
select id from h order by id desc limit 1,2
commit
set tidb_partition_prune_mode='dynamic'
create table c(id int primary key, a int, b int, key(a), key(b))
insert into c values(1,1,1),(2,2,2),(3,3,3)
alter table c cache
select * from c
select * from c where a=1
select * from c
select * from c where a=1
select /*+ use_index_merge(c) */ * from c where a=1 or b=2
select * from c where a>1 order by a desc limit 1
select * from c where id=2
select * from c where id in (2,3)
begin
select * from c where a=1
insert into c values(4,4,4)
select * from c where a>1
select * from c where id=4
commit
select * from c
insert into c values(5,5,5)
select * from c
create temporary table tt(id int primary key, a int, b varchar(10), key(a), unique key(b))
insert into tt values(1,1,'a'),(2,2,'b')
select * from tt where a=1
select * from tt where b='b'
select * from tt where id in (1,2)
begin
insert into tt values(3,3,'c')
update tt set a=5 where id=1
insert ignore into tt values(4,4,'c')
replace into tt values(5,5,'a')
insert into tt values(6,6,'b') on duplicate key update a=66
select * from tt
select * from tt where a>2 order by a desc
savepoint s1
delete from tt where id=2
rollback to s1
select * from tt
rollback
select * from tt
create global temporary table gt(id int primary key, a int, key(a)) on commit delete rows
begin
insert into gt values(1,1),(2,2)
select * from gt where a=2
insert into gt values(2,3)
update gt set a=a+1
select * from gt
commit
select * from gt
