create sequence sq19
create sequence `a.b`
create sequence SqUp
create table t17(i int)
create view v17 as select 1 a
select nextval(`a.b`)
select nextval(SqUp)
explain format='brief' select nextval(SqUp), lastval(ZR.sqUP), setval(`a.b`,3)
explain format='brief' select nextval('sq19')
explain format='brief' select nextval(v17)
explain format='brief' insert into t17 values(nextval(nosuch))
explain format='brief' insert into t17 select nextval(nosuch)
explain format='brief' update t17 set i=nextval(nosuch)
explain format='brief' delete from t17 where i=nextval(nosuch)
explain format='brief' select 1 from t17 where i=nextval(nosuch)
explain format='brief' select 1 from t17 where i=nextval(sq19)
explain format='brief' select nextval(zz.sq19)
explain format='brief' select (select nextval(nosuch))
explain format='brief' select nosuchcol, nextval(nosuch) from t17
explain format='brief' select nextval(nosuch) from nosuch2
explain format='brief' select nextval(nosuch,1)
update t17 set i=nextval(nosuch)
update t17 set i=nextval(t17)
delete from t17 where i=nextval(nosuch)
insert into t17 select nextval(nosuch) from t17
insert into t17 values(nextval(v17))
set @x=nextval(nosuch)
do nextval(nosuch)
do nextval(sq19)
select 1 from t17 where i=nextval(nosuch)
create table td(a int default nextval(sq19), b int)
insert into td(b) values(1)
show create table td
create view vs as select nextval(sq19) x
show create view vs
select x from vs
select nextval(sq19) from t17 union select nextval(nosuch)
select nextval(sq19) from (select nextval(nosuch)) x
use mysql
explain format='brief' select nextval(zr.sq19)
explain format='brief' select nextval(sq19)
select nextval(zr.sq19)
select x>0 from zr.vs
insert into zr.td(b) values(1)
use zr
-- 15 
create table t15(id int primary key,a datetime, t time)
prepare q from 'select date_literal(?)'
prepare q from 'select id from t15 where dateliteral(a) and id>?'
set tidb_enable_non_prepared_plan_cache=1
select id from t15 where a>date'2020-01-01' and id>1
select id from t15 where date(a)>'2020-01-01' and id>1
select id from t15 where date(a)>'2020-01-01' and id>1
select @@last_plan_from_cache
explain format='plan_cache' select id from t15 where date(a)>'2020-01-01' and id>1
explain format='plan_cache' select id from t15 where a>date'2020-01-01' and id>1
explain format='plan_cache' select id from t15 where t>time'1:0:0' and id>1
explain format='plan_cache' select id from t15 where a>timestamp'2020-01-01 1:1:1' and id>1
explain format='plan_cache' select id from t15 where time(a)>'1:0:0' and timestamp(a)>'2020-01-01' and id>1
set tidb_enable_non_prepared_plan_cache=0
-- 28
create table r(a int, b int, c int, unique key(c))
insert into r values(1,5,1),(1,6,2),(2,7,3)
select a,any_value(b)>0 from r group by a
select a,any_value(b)+1 from r group by a
select a,(any_value(b)) from r group by a
select a,+any_value(b) from r group by a
select a,-any_value(b) from r group by a
select a,abs(any_value(b)) from r group by a
select a,abs(any_value(a)) from r group by a
select a,any_value(b)+1 from r group by a,b
select a,any_value(b)+1 from r group by a order by 1
select a from r group by a order by any_value(b)
select a from r group by a order by any_value(b)+1
select a from r group by a having any_value(b)+1>0
select a,any_value(b)+1 from r group by a with rollup
select a,grouping(a) from r group by a with rollup
select a,grouping(a)+1 from r group by a with rollup
select a,grouping(a,b)+1 from r group by a,b with rollup
select a,grouping(b)+1 from r group by a with rollup
select a,b from r group by a with rollup
select any_value(b)+1 from r
select any_value(b)+1,a from r
select any_value(b),count(*) from r
select grouping(a),count(*) from r
select count(*),abs(any_value(b)) from r
select c,any_value(b)+1 from r group by c
select a,any_value(b)+sum(b) from r group by a
select a,sum(any_value(b)) from r group by a
select a,(select any_value(b)+1) from r group by a
select a, any_value(b)+1 x from r group by a, x
select any_value(b)+1 x from r group by any_value(b)+1
select a, any_value(b)+1 over_w, row_number() over(order by any_value(b)+1) from r group by a
select a, row_number() over(order by any_value(b)) from r group by a
select a,any_value(b)+1 from r where b=5 group by a
