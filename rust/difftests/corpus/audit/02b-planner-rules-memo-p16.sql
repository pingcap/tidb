create table h(a int, b int, c int)
insert into h values(1,0,1),(2,1,1),(3,2,1),(4,null,1),(5,3,1)
create table k(a int, b int, c int, key(b))
insert into k select * from h
set @d=1.0
set @e=1.5
set @i=2
set @s='1'
set @f=1e0
set @n=null
set @u=18446744073709551615
prepare p from 'select a,b from h where b in (?,?)'
execute p using @d,@i
execute p using @i,@d
execute p using @d,@d
execute p using @e,@i
execute p using @f,@i
execute p using @s,@i
execute p using @s,@d
execute p using @s,@s
execute p using @n,@d
execute p using @n,@i
execute p using @f,@d
prepare p from 'select a,b from h where b in (?)'
execute p using @d
execute p using @f
prepare p from 'select a,b from h where b not in (?,?)'
execute p using @d,@i
prepare p from 'select a,b from k where b in (?,?)'
execute p using @d,@i
execute p using @s,@d
prepare p from 'select a,b from h where b in (?,2)'
execute p using @d
prepare p from 'select a,b in (?,?) from h'
execute p using @d,@i
prepare p from 'select b,? in (b,?) from h'
execute p using @d,@i
prepare p from 'select ? in (?,?)'
execute p using @i,@d,@i
execute p using @i,@i,@d
prepare p from 'delete from h where b in (?,?)'
execute p using @d,@i
select * from h
prepare p from 'select a,b from h where b + ? = ?'
execute p using @u,@n
prepare p from 'select a,b from h where b in (1.0,2)'
execute p
set tidb_enable_prepared_plan_cache=0
prepare p from 'select a,b from k where b in (?,?)'
execute p using @d,@i
