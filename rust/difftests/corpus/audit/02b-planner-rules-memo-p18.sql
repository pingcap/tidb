create table h(a int, b int, c int, key(c))
insert into h values(1,0,0),(1,1,1),(1,2,2),(1,null,null),(1,3,3)
set @d=1.0
set @z=3.0
set @o=1
prepare p from 'select a,b from h where a = ? and b = ?'
execute p using @d,@d
prepare p from 'select a,b from h where a = ? and b > ?'
execute p using @d,@d
prepare p from 'select a,b from h where a = ? and b between ? and ?'
execute p using @d,@d,@z
prepare p from 'select a,b from h where a = ? and c = ?'
execute p using @d,@d
prepare p from 'select a,b from h where a = ? and c in (?,?)'
execute p using @d,@d,@z
prepare p from 'select a,b from h where a = ? and c in (?,?)'
execute p using @d,@d,@o
prepare p from 'select a,b from h where a = ? and c < ?'
execute p using @d,@z
prepare p from 'select a, b in (?,?), b = ?, b = ?, b < ? from h'
execute p using @d,@z,@d,@z,@z
prepare p from 'select a,b from h where a = ? and b <> ?'
execute p using @d,@d
prepare p from 'delete from h where b in (?,?)'
execute p using @d,@z
select * from h
