create table t(id int primary key, a int, b int, c varchar(20), key ia(a), key iab(a,b))
insert into t values (1,1,1,'a'),(2,null,2,'b'),(3,3,3,'c'),(4,null,null,'d'),(5,2,5,'e')
analyze table t all columns
-- expect-diff: open audit finding
explain format='brief' select a from t order by a is null, a
-- expect-diff: open audit finding
explain format='brief' select a from t use index(ia) order by a is null, a limit 2
-- expect-diff: open audit finding
explain format='brief' select a from t use index(ia) order by case when a is null then 1 else 0 end, a limit 2
select a from t use index(ia) order by a is null, a limit 2
create table p(id int primary key, a int, b int, key pb(b) where a is not null)
insert into p values (1,1,1),(2,null,1),(3,3,3)
prepare s from 'select * from p use index(pb) where b=? and a is not null'
set @x=1
execute s using @x
execute s using @x
prepare s from 'select * from p use index(pb) where b=? and a > 0'
execute s using @x
execute s using @x
show warnings
