create table t(id int primary key,a int, b varchar(10), key(a), key(b))
insert into t values(1,1,'1'),(2,2,'2'),(3,null,null),(4,4,'x')
set @i=1,@j=2,@n=null,@s='1',@d=1.0,@r=1e0
prepare p1 from 'select id from t where a=?'
execute p1 using @i
execute p1 using @n
execute p1 using @j
prepare p2 from 'select id from t where a<=>?'
execute p2 using @i
execute p2 using @n
execute p2 using @j
prepare p3 from 'select id from t where a<=>? and id>?'
execute p3 using @i,@i
execute p3 using @n,@i
execute p3 using @n,@n
prepare p4 from 'select a+? from t where id=1'
execute p4 using @n
execute p4 using @i
execute p4 using @s
execute p4 using @d
execute p4 using @r
prepare p5 from 'select id from t where b<=>?'
execute p5 using @s
execute p5 using @n
execute p5 using @i
prepare p6 from 'select id from t where a in (?,?)'
execute p6 using @n,@n
execute p6 using @i,@n
execute p6 using @i,@j
prepare p7 from 'select id,a from t where a>? or a is null'
execute p7 using @i
execute p7 using @n
