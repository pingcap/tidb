create table p(id int, a int, b varchar(10), key ia(a), primary key(id) nonclustered) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than maxvalue)
insert into p values(1,1,'a'),(2,2,'b'),(11,1,'c'),(12,3,'d'),(21,1,'e'),(22,4,'f')
create table q(id int primary key, a int, b int, key(a), key(b)) partition by hash(id) partitions 3
insert into q values(1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)
create table n(id int primary key, a int, b int, key(a), key(b))
insert into n values(1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)
set tidb_partition_prune_mode='dynamic'
begin
insert into p values(3,1,'g'),(13,1,'h'),(23,5,'i')
insert into q values(6,6,6),(7,7,7)
insert into n values(6,6,6),(7,7,7)
update p set a=9 where id=22
update q set a=9 where id=2
select /*+ use_index_merge(p) */ * from p where a=1 or id=22
select /*+ use_index_merge(q) */ * from q where a=6 or b=2
select /*+ use_index_merge(q) */ * from q where a>5 or b=3
select /*+ use_index_merge(n) */ * from n where a=6 or b=2
rollback
set tidb_partition_prune_mode='static'
begin
explain format='brief' select /*+ use_index_merge(q) */ * from q where a=6 or b=2
insert into p values(3,1,'g'),(13,1,'h'),(23,5,'i')
insert into q values(6,6,6),(7,7,7)
insert into n values(6,6,6),(7,7,7)
update p set a=9 where id=22
update q set a=9 where id=2
explain format='brief' select /*+ use_index_merge(q) */ * from q where a=6 or b=2
select /*+ use_index_merge(p) */ * from p where a=1 or id=22
select /*+ use_index_merge(q) */ * from q where a=6 or b=2
select /*+ use_index_merge(q) */ * from q where a>5 or b=3
select /*+ use_index_merge(q) */ * from q where a>5 and b>2
select /*+ use_index_merge(q,a,b) */ * from q partition(p1) where a>5 or b=1
select /*+ use_index_merge(n) */ * from n where a=6 or b=2
select /*+ use_index(q,a) */ * from q where a=6
select /*+ use_index(q,a) */ a from q where a=6
update /*+ use_index_merge(q) */ q set b=100 where a=6 or b=2
select * from q
rollback
select /*+ use_index_merge(p) */ * from p where a=1 or id=22
select /*+ use_index_merge(q) */ * from q where a=5 or b=2
select * from information_schema.storage_class_transitions
