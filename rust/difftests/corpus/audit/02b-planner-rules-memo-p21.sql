create table h(a int, b int, c int)
insert into h values(1,2,1),(2,2,2),(3,2,3)
set @u=18446744073709551615
set @n=null
set @o=-1
set @p=2
prepare p from 'explain format=''brief'' select a from h where c + ? = ? and b in (?,?)'
execute p using @u,@n,@o,@o
prepare p from 'select a from h where c + ? = ? and b in (?,?)'
-- expect-diff: open audit finding
execute p using @u,@n,@o,@o
-- expect-diff: open audit finding
execute p using @u,@n,@o,@p
-- expect-diff: open audit finding
execute p using @u,@n,@p,@p
prepare p from 'select a from h where c + ? = ? and b < ?'
execute p using @u,@n,@o
prepare p from 'select a from h where c + ? = ? and b < 0'
execute p using @u,@n
select a from h where c + 18446744073709551615 = 5 and b < 0
select a from h where c + 18446744073709551615 = 5 and b in (-1,-1)
select a from h where c + 18446744073709551615 = 5 and b in (-1,-2)
