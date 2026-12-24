create table h(a int, b int)
insert into h values(1,0),(2,1),(3,2),(4,null),(5,3)
set @d=1.0
set @i=2
set @z=3.0
set @y=1.50
prepare p from 'select a,b from h where b in (?,?)'
execute p using @z,@d
execute p using @d,@z
execute p using @y,@d
prepare p from 'select a,b from h where b in (?,?,?)'
execute p using @d,@z,@i
execute p using @i,@z,@d
execute p using @i,@d,@z
explain format='brief' select * from h where b in (1.0,3.0)
prepare p from 'explain format=''brief'' select * from h where b in (?,?)'
execute p using @z,@d
execute p using @d,@z
prepare p from 'select a,b from h where b in (?,3.0)'
execute p using @d
prepare p from 'select a,b from h where b in (3.0,?)'
execute p using @d
prepare p from 'select a,b from h where b in (3.0,1.0)'
execute p
