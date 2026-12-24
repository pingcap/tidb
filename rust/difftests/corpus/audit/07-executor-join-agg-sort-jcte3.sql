create table e(x json,k int)
insert into e values('9007199254740993',5),('9007199254740992',6),('9007199254740992.0',7),('0',8),('-0.0',9),('1',10)
set @@session.tidb_hash_join_version='legacy'
select a.k,b.k from e a join e b on a.x=b.x order by 1,2
select a.k,b.k from e a join e b on a.x<=>b.x order by 1,2
select a.k from e a where a.x in (select x from e)
select a.k from e a where a.x in (select x from e where k=5)
select a.k from e a where a.x not in (select x from e where k=5)
select a.k from e a where a.x not in (select x from e where k=8)
select a.k from e a where not exists (select 1 from e b where a.x=b.x and b.k=7)
select a.k,b.k from e a left join e b on a.x=b.x and b.k=7
set @@session.tidb_hash_join_version='optimized'
select a.k from e a where a.x not in (select x from e where k=5)
select a.k from e a where a.x not in (select x from e where k=8)
