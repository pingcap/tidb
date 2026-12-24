use s1
create table if not exists pp(a int primary key, b varchar(10))
replace into pp values(1,'x'),(2,'y')
set @a=1
prepare p1 from 'select ?+1 union all select b from pp'
execute p1 using @a
prepare p1 from '(select ?+1, sum(a) from pp) order by 1'
execute p1 using @a
prepare p1 from 'with c as (select ?+1 from pp) select * from c'
execute p1 using @a
prepare p1 from 'select * from (select ?+1, a from pp) x'
execute p1 using @a
prepare p1 from 'drop table if exists pq'
prepare p1 from 'explain select * from pp where a=?'
execute p1 using @a
prepare p1 from 'show tables like ?'
prepare p1 from 'select 1; select 2'
prepare p1 from ''
prepare p1 from 'select a from pp where a > ? limit ?'
execute p1 using @a
execute p1 using @a,@a
execute p1
prepare p1 from 'select from'
show warnings
execute p1 using @a,@a
deallocate prepare p1
deallocate prepare p1
prepare p2 from 'insert into pp values(?,?) on duplicate key update b=values(b)'
set @z='q'
execute p2 using @a,@z
execute p2 using @a,@nope
select * from pp
prepare p3 from 'select a, ? as k, (select ?) from pp where b in (?, ?) group by a having k > ? order by ?'
execute p3 using @a,@a,@z,@z,@nope,@a
prepare p3 from 'set @q = ?'
execute p3 using @a
select @q
prepare p3 from 'begin'
execute p3
prepare p4 from 'commit'
execute p4
