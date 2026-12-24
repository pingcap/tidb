create table e(x json,k int)
insert into e values('-0.0',0),('0.0',1),('0',2),('[0]',3),('[-0.0]',4),('9007199254740993',5),('9007199254740992.0',6),('18446744073709551615',7),('1.8446744073709552e19',8)
select a.k,b.k from e a join e b on a.x<=>b.x order by 1,2
select a.k from e a where a.x in (select x from e where k in (1,4,6,7))
select a.k from e a where a.x not in (select x from e where k in (1,4,6,7))
select a.k from e a where exists (select 1 from e b where a.x=b.x and b.k in (1,4,6,7))
set @@session.tidb_hash_join_version='legacy'
select a.k,b.k from e a join e b on a.x<=>b.x order by 1,2
select a.k,b.k from e a join e b on a.x=b.x order by 1,2
select a.k from e a where a.x in (select x from e where k in (1,4,6,7))
explain format='brief' select a.k from e a where a.x in (select x from e where k in (1,4,6,7))
create table f(x double,k int)
insert into f values(-0e0,0),(0e0,1),(1,2)
select a.k,b.k from f a join f b on a.x<=>b.x
select a.k,b.k from f a join e b on a.x<=>b.x
select a.k from f a where a.x not in (select x from f where k=1)
