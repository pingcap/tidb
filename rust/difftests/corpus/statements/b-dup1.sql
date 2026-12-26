## key_partitioning_skips_an_expression_index
create table g1(a int not null, b int not null, unique key x((a+1)) global, unique key y(b)) partition by key() partitions 4;
show create table g1;
insert into g1 values (1,10),(2,20),(3,30),(4,40),(5,50),(6,60),(7,70),(8,80);
select a from g1 partition(p0) order by a;
select a from g1 partition(p1) order by a;
select a from g1 partition(p2) order by a;
select a from g1 partition(p3) order by a;
create table k1(a int not null, b int not null, unique key ((a+1)), unique key(b)) partition by key() partitions 4;
create table k2(a int not null, b int not null, unique key u1(a) where b > 3, unique key u2(b)) partition by key() partitions 4;
create table g2(a int not null, b int not null, unique key x((a+1)));
alter table g2 partition by key() partitions 2;
show create table g2;
alter table g2 add unique key y(b);
alter table g2 partition by key() partitions 2 update indexes (x global);
show create table g2;
## lock_stats_names_its_partitions
create table s1(a int);
create table s2(a int) partition by hash(a) partitions 2;
lock stats s1 partition p0;
lock stats s2 partition p0, p9;
lock stats s2 partition P0;
show stats_locked;
unlock stats s2 partition p9;
unlock stats s1 partition p0;
