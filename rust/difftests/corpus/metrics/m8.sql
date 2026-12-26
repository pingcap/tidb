drop table if exists mt7
create table mt7 (a int primary key, b int, c int, d int, key ib(b), key id(d))
insert into mt7 values (1,1,1,1),(2,2,2,2),(3,3,3,3)
select * from mt7 use index(ib) where b < 3
select /*+ use_index_merge(mt7, ib, id) */ * from mt7 where b = 1 or d = 2
select * from mt7 order by c
select * from mt7 order by c limit 1
select /*+ hash_agg() */ c, sum(a) from mt7 group by c
select /*+ stream_agg() */ c, sum(a) from mt7 group by c
select /*+ hash_join(x, y) */ * from mt7 x join mt7 y on x.c = y.c
select /*+ merge_join(x, y) */ * from mt7 x join mt7 y on x.a = y.a
select /*+ inl_join(y) */ * from mt7 x join mt7 y on x.c = y.a
select /*+ inl_hash_join(y) */ * from mt7 x join mt7 y on x.c = y.a
select (select /*+ no_decorrelate() */ sum(y.c) from mt7 y where y.a > x.a) from mt7 x
explain select * from mt7 order by c
select /*+ index_lookup_pushdown(mt7, ib) */ * from mt7 where b < 3
