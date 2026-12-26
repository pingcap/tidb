drop table if exists mt6
create table mt6 (a int primary key, b int, c int, key ib(b), key ic(c))
insert into mt6 values (1,1,1),(2,2,2),(3,3,3)
select * from mt6 use index(ib) where b < 3
select /*+ use_index_merge(mt6) */ * from mt6 where b = 1 or c = 2
select * from mt6 order by c + 1
select * from mt6 order by c + 1 limit 1
select /*+ hash_agg() */ b + 1, sum(a) from mt6 group by b + 1
select /*+ stream_agg() */ b, sum(a) from mt6 use index(ib) group by b
select /*+ hash_join(x, y) */ * from mt6 x join mt6 y on x.c = y.b
select /*+ merge_join(x, y) */ * from mt6 x join mt6 y on x.a = y.a
select /*+ inl_join(y) */ * from mt6 x join mt6 y on x.c = y.a
select /*+ inl_hash_join(y) */ * from mt6 x join mt6 y on x.c = y.a
select /*+ no_decorrelate() */ (select /*+ no_decorrelate() */ sum(y.b) from mt6 y where y.a > x.a) from mt6 x
select * from mt6 where a = 1
explain select * from mt6 order by c + 1
explain analyze select * from mt6 order by c + 1
