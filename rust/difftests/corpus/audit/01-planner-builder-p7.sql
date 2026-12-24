create table r(a int, b int, c varchar(10), key(b)) partition by range(a)(partition p0 values less than (10),partition p1 values less than (20),partition pm values less than maxvalue)
create table l(a int, b int) partition by list(a)(partition p0 values in (1,2,null),partition p1 values in (3,4),partition pd default)
create table lc(a varchar(10), b int) partition by list columns(a)(partition p0 values in ('a','b'),partition p1 values in ('c',null))
create table rc(a datetime, b int) partition by range columns(a)(partition p0 values less than ('2020-01-01'),partition p1 values less than ('2021-01-01'),partition p2 values less than (maxvalue))
create table rcc(a int, b int, c int) partition by range columns(a,b)(partition p0 values less than (1,5),partition p1 values less than (1,10),partition p2 values less than (5,maxvalue),partition p3 values less than (maxvalue,maxvalue))
create table ry(a datetime, b int) partition by range(year(a))(partition p0 values less than (2020),partition p1 values less than (2021),partition p2 values less than maxvalue)
create table ru(a timestamp, b int) partition by range(unix_timestamp(a))(partition p0 values less than (1577808000),partition p1 values less than maxvalue)
create table hh(a int, b int) partition by hash(a+1) partitions 4
create table hy(a date) partition by hash(to_days(a)) partitions 3
create table k(a varchar(10), b int) partition by key(a) partitions 3
create table ru2(a bigint unsigned) partition by range(a)(partition p0 values less than (5),partition p1 values less than (18446744073709551615))
insert into r values(1,1,'a'),(11,2,'b'),(25,3,'c'),(null,4,'d'),(9,5,'e'),(10,6,'f')
insert into l values(1,1),(null,2),(3,3),(77,4)
insert into lc values('a',1),('c',2),(null,3)
insert into rc values('2019-05-05',1),('2020-05-05',2),('2022-01-01',3),(null,4)
insert into rcc values(1,1,1),(1,7,2),(1,10,3),(4,99,4),(5,5,5),(null,1,6),(9,9,7)
insert into ry select * from rc
insert into ru values('2019-05-05',1),('2020-05-05',2)
insert into hh values(-5,1),(-1,2),(0,3),(1,4),(7,5),(null,6)
insert into hy values('2020-01-01'),('2020-01-02'),(null)
insert into k values('a',1),('b',2),(null,3)
insert into ru2 values(1),(6),(18446744073709551614)
insert into ru2 values(18446744073709551615)
insert into lc values('zz',1)
explain format='brief' select * from r where a=1
explain format='brief' select * from r where a<10
explain format='brief' select * from r where a<=10
explain format='brief' select * from r where a>9
explain format='brief' select * from r where a>=20
explain format='brief' select * from r where a is null
explain format='brief' select * from r where a in (1,25)
explain format='brief' select * from r where a=1 or b=1
explain format='brief' select * from r where a=1 or a=15
explain format='brief' select * from r where a+1=2
explain format='brief' select * from r where a='1'
explain format='brief' select * from r where a=1.5
explain format='brief' select * from r where a<9.5
explain format='brief' select * from r where a<=>null
explain format='brief' select * from r where a between 5 and 15
explain format='brief' select * from r where not(a>5)
explain format='brief' select * from r where a!=5
explain format='brief' select * from r where a=1 and a=2
explain format='brief' select * from r partition(p0,p1) where a>15
explain format='brief' select * from l where a=1
explain format='brief' select * from l where a>2
explain format='brief' select * from l where a is null
explain format='brief' select * from l where a in (1,99)
explain format='brief' select * from l where a=1 or a=3
explain format='brief' select * from l where a not in (1,2)
explain format='brief' select * from lc where a='a'
explain format='brief' select * from lc where a>'b'
explain format='brief' select * from lc where a='A'
explain format='brief' select * from rc where a='2020-01-01'
explain format='brief' select * from rc where a<'2020-01-01'
explain format='brief' select * from rc where a>'2020-06-01' and a<'2020-07-01'
explain format='brief' select * from rc where a='abc'
explain format='brief' select * from rcc where a=1
explain format='brief' select * from rcc where a=1 and b<5
explain format='brief' select * from rcc where a=1 and b>=5 and b<10
explain format='brief' select * from rcc where a>1
explain format='brief' select * from rcc where b=3
explain format='brief' select * from ry where a='2020-05-05'
explain format='brief' select * from ry where a>'2020-05-05'
explain format='brief' select * from ry where a between '2020-01-01' and '2020-12-31'
explain format='brief' select * from ry where year(a)=2020
explain format='brief' select * from ru where a='2020-05-05'
explain format='brief' select * from ru where a<'2020-01-01'
explain format='brief' select * from hh where a=1
explain format='brief' select * from hh where a in (1,2)
explain format='brief' select * from hh where a between 1 and 2
explain format='brief' select * from hh where a>1 and a<4
explain format='brief' select * from hh where a is null
explain format='brief' select * from hh where a+1=2
explain format='brief' select * from hy where a='2020-01-01'
explain format='brief' select * from k where a='a'
explain format='brief' select * from k where a in ('a','b')
explain format='brief' select * from k where a is null
explain format='brief' select * from ru2 where a>5
explain format='brief' select * from ru2 where a=-1
explain format='brief' select * from ru2 where a>-1
select * from r where a<=10 order by b
select * from r where a>9 or a is null order by b
select * from l where a not in (1,2)
select * from l where a<>3 or a is null order by b
select * from lc where a>='b'
select * from rcc where a=1 and b>=5
select * from rcc where a<1 or a is null
select * from rcc where (a,b)>(1,7)
select * from ry where a<'2020-06-01' order by b
select * from hh where a in (-5,0,1) order by b
select * from hh where a<0
select * from hh where a<=>null
select * from ru2 where a>5
select r.b from r join l on r.a=l.a order by 1
select /*+ inl_join(r) */ r.b from r join l on r.b=l.b order by 1
select /*+ inl_hash_join(hh) */ hh.b from l join hh on hh.a=l.a order by 1
select max(a),min(a),count(*) from r partition(p1,pm)
select * from r partition(nosuch)
select * from r partition(p0,p0)
insert into r partition(p0) values(15,1,'x')
insert into r partition(p1) values(15,1,'x')
update r partition(p1) set a=5 where a=15
update r partition(p0) set b=99 where a=15
delete from r partition(p0)
select * from r order by a,b
select * from r order by b limit 2
select b from r order by b desc limit 2
set tidb_partition_prune_mode='static'
explain format='brief' select * from r where a<=10
explain format='brief' select * from r where a=11
explain format='brief' select count(*) from r
explain format='brief' select * from r where a>5 order by b limit 1
select * from r where a<=11 order by b
select count(*),max(a) from r
select * from r a join r b on a.a=b.a order by 1
select * from l where a in (select a from r) order by 1
set tidb_partition_prune_mode='dynamic'
explain format='brief' select * from r where a=11 for update
-- expect-diff: open audit finding
explain select * from r for update skip locked
explain select * from hh for update nowait
explain select * from hh for update of hh
-- expect-diff: open audit finding
explain select * from hh x join k y on x.b=y.b for update of x
-- expect-diff: open audit finding
explain select * from hh x join k y on x.b=y.b for update of hh
explain select * from hh x join k y on x.b=y.b for update of zz
explain select * from hh for share
set tidb_enable_noop_functions=1
explain select * from hh for share
-- expect-diff: open audit finding
explain select * from hh for share skip locked
explain select * from hh for share nowait
explain select * from hh lock in share mode
explain select * from hh limit 1 for update
explain select count(*) from hh for update
explain select * from (select * from hh for update) x
explain select * from hh where a in (select a from k for update)
explain select a from hh union select a from ru2 for update
begin
-- expect-diff: open audit finding
explain select * from hh for update skip locked
explain select * from hh where a=1 for update wait 5
rollback
begin optimistic
explain select * from hh for update
rollback
set tidb_enable_shared_lock_promotion=1
explain select * from hh for share
