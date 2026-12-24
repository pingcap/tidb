create table t4(a int not null, b int not null, c int, d varchar(10), primary key(a,b) clustered, key iab(b,a)) partition by range(a) (partition p0 values less than (5), partition p1 values less than (10), partition p2 values less than (maxvalue))
create table s4(a int not null, b int not null, c int, d varchar(10), primary key(a,b) clustered, key iab(b,a))
insert into t4 values (1,1,1,'a'),(2,2,2,'b'),(3,3,3,'c'),(7,7,7,'d'),(8,8,8,'e'),(9,9,9,'f'),(12,12,12,'g')
insert into s4 values (1,1,1,'a'),(2,2,2,'b'),(3,3,3,'c'),(7,7,7,'d'),(8,8,8,'e'),(9,9,9,'f'),(12,12,12,'g')
analyze table t4,s4
alter table t4 set hypo tiflash replica 1
alter table s4 set hypo tiflash replica 1
set tidb_allow_mpp=1
set tidb_enforce_mpp=1
-- expect-diff: open audit finding
explain select count(x.b),count(x.d) from t4 x where x.a >= 8
show warnings
-- expect-diff: open audit finding
explain select count(x.b),count(x.d) from s4 x where x.a >= 8
show warnings
explain select count(x.b),count(x.d) from s4 x
explain select count(x.b),count(x.d) from t4 x
explain select count(*) from s4 x where x.a >= 8
explain select b, count(*) from s4 x group by b
explain select b, count(*) from t4 x group by b
-- expect-diff: open audit finding
explain format='verbose' select count(x.b),count(x.d) from s4 x where x.a >= 8
-- expect-diff: open audit finding
explain select /*+ read_from_storage(tiflash[x]) */ count(x.b),count(x.d) from s4 x where x.a >= 8
-- expect-diff: open audit finding
explain format='verbose' select /*+ read_from_storage(tiflash[x]) */ count(x.b),count(x.d) from s4 x where x.a >= 8
-- expect-diff: open audit finding
explain format='verbose' select /*+ read_from_storage(tikv[x]) */ count(x.b),count(x.d) from s4 x where x.a >= 8
