create table h(a int,b int,c int)
insert into h values(1,2,1)
prepare p from 'select a from h where c + ? = ? and b in (?,?)'
set @u=18446744073709551615,@n=null,@o=2,@w=3
explain format='brief' execute p using @u,@n,@o,@o
execute p using @u,@n,@o,@o
execute p using @u,@n,@o,@w
execute p using @u,@o,@o,@o
prepare p2 from 'select a from h where c + ? = ? and b > ?'
execute p2 using @u,@n,@n
execute p2 using @u,@n,@o
prepare p3 from 'select a from h where c + ? = ? and b in (?)'
execute p3 using @u,@n,@o
prepare p4 from 'select a from h where c + ? = ? and b + ? = 4'
execute p4 using @u,@n,@o
prepare p5 from 'select a from h where c + ? = ? and b in (2,3)'
execute p5 using @u,@n
prepare p6 from 'select a from h where c + 18446744073709551615 = ? and b in (?,3)'
execute p6 using @n,@o
prepare p7 from 'select c + ? = ? from h'
execute p7 using @u,@n
select a from h where c + 18446744073709551615 = null and b in (2,2)
select a from h where c + 18446744073709551615 = null and b in (2,3)
