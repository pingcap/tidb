create table h(a int,b int)
insert into h values(1,0),(1,1),(1,2),(1,3)
set @d=1.0
set @z=3.0
prepare p from 'select b from h where b in (?,?)'
execute p using @d,@z
prepare q from 'delete from h where b in (?,?)'
execute q using @d,@z
select b from h
