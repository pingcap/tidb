create table e(x json,k int)
insert into e values('9007199254740993',5),('9007199254740992',6),('9007199254740992.0',7),('0',8),('-0.0',9),('1',10)
select @@tidb_hash_join_version
select a.k from e a where a.x in (select x from e)
select a.k from e a where a.x not in (select x from e where k=5)
explain format='brief' select a.k from e a where a.x not in (select x from e where k=5)
explain format='brief' select a.k,b.k from e a join e b on a.x<=>b.x
create table v(x vector(2),k int)
insert into v values('[0,1]',1),('[-0,1]',2),('[1,1]',3),(null,4)
-- expect-diff: open audit finding
select a.k,b.k from v a join v b on a.x=b.x
select a.k,b.k from v a join v b on a.x<=>b.x
select a.k from v a where a.x not in (select x from v where k=1)
