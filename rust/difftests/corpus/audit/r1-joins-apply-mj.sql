create table a(id int primary key, k int, key(k))
create table b(id int primary key, k int, key(k))
insert into a values (1,1),(2,2),(3,null)
insert into b values (1,1),(2,2),(3,null)
select /*+ inl_merge_join(b) */ * from a join b on a.k=b.k
show warnings
explain format='brief' select /*+ inl_merge_join(b) */ * from a join b on a.k=b.k
