create table t(a int primary key,b varchar(10),e enum('0','a','b'),s set('x','y'),j json,bt bit(4))
create table u(a int,b varchar(10))
insert into t values(1,'0','0','x','1',0),(2,'1a','a','','0',1),(3,'','b','x,y','"a"',2),(4,null,null,null,null,null)
insert into u values(1,'z'),(2,'y')
create view v1 as select a,b from t where ''
create view v2 as select a,b from t where 'abc'
create view v3 as select a,b from t where '1abc'
create view v4 as select a,b from t where a>'1x'
create view v5 as select a,b from t where b
select count(*) from v1
select count(*) from v2
select count(*) from v3
select count(*) from v4
select count(*) from v5
insert into u select * from v1
insert into u select * from v2
insert into u select * from v3
insert into u select * from v4
insert into u select * from v5
insert into u select a,b from t where ''
insert into u select a,b from t where 'abc'
insert into u select a,b from t where b
update u set b='q' where a in (select a from v1)
update u set b='q' where a in (select a from v3)
update u set b='q' where a in (select a from v5)
update u,v1 set u.b='r' where u.a=v1.a
update u set b='q' where 'abc'
update u set b='q' where '1abc'
delete from u where 'abc'
delete from u where a in (select a from v2)
delete u from u,v3 where u.a=v3.a and ''
select * from u order by a,b
select a from t where b order by a
select a from t where e order by a
select a from t where s order by a
select a from t where j order by a
select a from t where bt order by a
select a from t where not e order by a
select a from t where e or s order by a
select a from t where if(a>1,e,'0') order by a
select a from t where if(a>1,e,s) order by a
select a from t where case when a=1 then e when a=2 then b else s end order by a
select a from t where ifnull(e,'1') order by a
select a from t where ifnull(b,e) order by a
select a from t where coalesce(e,s) order by a
select a from t where elt(1,e) order by a
select a from t where if(a>1,bt,'0') order by a
select a from t where if(a>1,j,'0') order by a
select a, if(e,1,0), if(s,1,0), e+0, s+0, e and 1, s xor 1, !e from t order by a
select a from t where e='a' or e=1 order by a
select a from t where e in (1,'b') order by a
select a from t where s=1 or s='x,y' order by a
select a from t having e order by a
select a from t having b order by a
select t.a from t join u on t.e order by 1
select t.a from t left join u on t.e and t.a=u.a order by 1
select count(*) from t where if(a,b,b)
select * from t join u using(a) where 0
select t.b,u.b from t join u using(a) where 0
select * from t natural join u where null
select a from t join u using(a) where 0 order by t.a
select count(u.a),max(t.b) from t join u using(a) where 0
select u.a from t left join u using(a) where 1=0 group by u.a
select a from t right join u using(a) where false
select a from (select 1 a) x where '0.0'
select a from (select 1 a) x where '0.1'
select a from (select 1 a) x where 0.1
select a from (select 1 a) x where 1e-10
select a from (select 1 a) x where '1e-10'
select a from (select 1 a) x where ' 1'
select a from (select 1 a) x where cast('0' as binary)
select a from (select 1 a) x where cast('0' as json)
select a from (select 1 a) x where cast('{}' as json)
select a from (select 1 a) x where cast('[]' as json)
select a from (select 1 a) x where cast('0' as date)
select a from (select 1 a) x where time'00:00:00'
select a from (select 1 a) x where time'00:00:00.1'
select a from (select 1 a) x where date'2020-01-01'
select a from (select 1 a) x where b'0'
select a from (select 1 a) x where x'00'
select a from (select 1 a) x where x'31'
select a from (select 1 a) x where null is null and '' is not null
select a from (select 1 a) x where row(1,2)
select a from (select 1 a) x where (select 1,2)
select a from (select 1 a) x where (1,2)=(1,2)
