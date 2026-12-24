create table h(a int, b int, c int)
insert into h values(1,2,1),(2,2,2),(3,2,3)
set @u=18446744073709551615
set @n=null
set @o=-1
select a from h where c + 18446744073709551615 = null
select a from h where c + 18446744073709551615 = null and b in (-1,2)
select a from h where b in (-1,2) and c + 18446744073709551615 = null
select a from h where b + 18446744073709551615 = 5
prepare p from 'select a from h where c + ? = ?'
execute p using @u,@n
prepare p from 'select a from h where c + ? = ? and b in (?,?)'
-- expect-diff: open audit finding
execute p using @u,@n,@o,@o
prepare p from 'select a from h where ? and (c + ? = ? and b in (?,?))'
-- expect-diff: open audit finding
execute p using @o,@u,@n,@o,@o
prepare p from 'select a from h where c = ? and c + ? = ?'
execute p using @o,@u,@n
prepare p from 'select a from h where ifnull(c,1)=? and c + ? = ?'
execute p using @o,@u,@n
