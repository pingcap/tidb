create table d(x json,k int)
insert into d values('1',0),('1.0',1),('{"a":1}',2),('{"a":1.0}',3),('true',4),('-0.0',5),('0',6),(null,90),(null,91)
with recursive c(x) as (select x from d where k<1 union select d.x from c join d on 1=1) select x from c
select count(*) from (select distinct x from d) a join (select distinct x from d) b on a.x<=>b.x
select a.k,b.k from d a join d b on a.x<=>b.x order by 1,2
select a.k,b.k from d a join d b on a.x=b.x order by 1,2
select /*+ inl_join(b) */ a.k,b.k from d a join d b on a.x=b.x order by 1,2
select x,count(*) from d group by x
select a.k,b.k from d a, d b where (a.x=b.x) is true
select a.k, a.x in (select x from d where k in (1,3,6)) from d a
select a.k from d a where a.x not in (select x from d where k in (1,3,6))
create table e(x json,k int)
insert into e values('-0.0',0),('0.0',1),('0',2),('[0]',3),('[-0.0]',4),('9007199254740993',5),('9007199254740992.0',6),('18446744073709551615',7),('1.8446744073709552e19',8)
select a.k,b.k from e a join e b on a.x=b.x order by 1,2
select a.k,b.k from e a, e b where (a.x=b.x) is true
select x,count(*) from e group by x
select count(distinct x) from e
with recursive c(x) as (select x from e union select e.x from c join e on 1=1) select x from c
