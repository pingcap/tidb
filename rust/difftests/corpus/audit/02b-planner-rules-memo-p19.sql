create table h(a int, b int, k varchar(5))
insert into h values(1,0,'x'),(1,1,'x'),(1,2,'x'),(1,3,'x')
set @d=1.0
set @z=3.0
set @s='3'
set @f=3e0
set @t='3x'
prepare p from 'select b from h where b in (?,?)'
execute p using @d,@s
execute p using @s,@d
execute p using @d,@f
execute p using @f,@d
execute p using @s,@s
execute p using @f,@f
execute p using @d,@t
prepare p from 'select b from h where k = ? and b in (?,?)'
set @k='x'
execute p using @k,@d,@z
prepare p from 'select b from h where b + 0 in (?,?)'
execute p using @d,@z
prepare p from 'select b from h where k = ''x'' and b in (?)'
execute p using @z
