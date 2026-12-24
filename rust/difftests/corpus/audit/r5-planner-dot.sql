create table p(`x.a` int, a int, b int) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than maxvalue)
insert into p values(5,15,1),(15,5,2),(25,5,3),(5,25,4)
select * from p where `x.a`=5
select * from p where `x.a`>20
select * from p where a=15
select * from p where a=5 and `x.a`=15
select /*+ set_var(tidb_partition_prune_mode='static') */ * from p where `x.a`=5
update p set b=b+10 where `x.a`=5
delete from p where `x.a`=25
select * from p
create table h(`x.a` int, a int, b int, key(b), unique key(`x.a`,a)) partition by hash(a) partitions 4
insert into h values(1,2,3),(2,1,4),(3,3,5),(1,1,6)
select * from h where `x.a`=1
select * from h where a=1
select * from h where `x.a`=1 and a=2
select * from h where b=3 and `x.a`=1
create table l(`x.a` int, a int, b int) partition by list(a) (partition p0 values in (1,2), partition p1 values in (3,4))
insert into l values(1,3,1),(3,1,2),(4,2,3)
select * from l where `x.a`=1
select * from l where `x.a`=3
create table lc(`x.a` int, a int, b int) partition by list columns(a) (partition p0 values in (1,2), partition p1 values in (3,4))
insert into lc values(1,3,1),(3,1,2),(4,2,3)
select * from lc where `x.a`=1
create table rc(`x.a` int, a int, b int) partition by range columns(a,b) (partition p0 values less than (10,10), partition p1 values less than (20,20))
insert into rc values(1,15,1),(15,1,2)
select * from rc where `x.a`=1
create table k(`x.a` int, a int, b int) partition by key(a) partitions 5
insert into k values(1,15,1),(15,1,2),(2,3,4),(3,2,5)
select * from k where `x.a`=1
select * from k where `x.a`=2
select * from k where `x.a`=15
