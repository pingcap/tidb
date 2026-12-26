create temporary table l(id int primary key, b int, key(b))
insert into l values(1,1)
create table ca(id int primary key, b int, c int, key(b))
insert into ca values(1,1,1)
alter table ca cache
create global temporary table g(id int primary key, b int) on commit delete rows
create table n(id int primary key)
select sleep(1.2)
set @@tidb_read_staleness=-1
select * from l
select * from l where id=1
select * from l where id in (1,2)
select b from l use index(b) where b=1
select * from ca
select * from ca where id=1
select * from ca where id in (1,2)
select b from ca use index(b)
select * from ca use index(b) where b=1
select /*+ use_index_merge(ca) */ * from ca where id=1 or b=1
select * from g
explain select * from ca
explain select * from ca where id=1
explain analyze select * from ca where id=1
select * from n join ca on n.id=ca.id
select * from n join ca on n.id=ca.id where n.id=1
select count(*) from ca
select * from n where id in (select id from ca)
select * from n where id=(select id from ca limit 1)
prepare s from 'select * from ca where id=?'
set @a=1
execute s using @a
select * from n
insert into n select id+5 from ca
set @@tidb_read_staleness=0
select * from ca where id=1
start transaction read only as of timestamp now()
select * from l
select * from ca where id=1
select * from ca
rollback
select * from ca as of timestamp now() where id=1
select * from l as of timestamp now()
