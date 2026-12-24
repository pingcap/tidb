create table g(id int primary key, a int, s varchar(100), key(a))
insert into g values(1,1,'h'),(2,2,'h'),(12,12,'k')
set @v='12xy',@h='h',@z='0x',@d='2020-01-01x'
prepare p1 from 'select id from g where cast(? as signed)=12'
execute p1 using @v
-- expect-diff: open audit finding
show warnings
execute p1 using @v
execute p1 using @v
prepare p2 from 'select id from g where a=?'
execute p2 using @v
show warnings
execute p2 using @v
show warnings
prepare p3 from 'select id from g where a>? and s=?'
execute p3 using @v,@h
show warnings
execute p3 using @v,@h
show warnings
prepare p4 from 'delete from g where s=? and cast(? as signed)=13'
execute p4 using @h,@v
execute p4 using @h,@v
execute p4 using @h,@v
prepare p5 from 'update g set a=a+? where id=1'
execute p5 using @v
execute p5 using @v
prepare p6 from 'update g set a=a+1 where a=? and s=?'
execute p6 using @v,@h
execute p6 using @v,@h
prepare p7 from 'select id from g where a+?>5'
execute p7 using @v
-- expect-diff: open audit finding
show warnings
execute p7 using @v
prepare p8 from 'select id from g where date(?)>''2000-01-01'''
-- expect-diff: open audit finding
execute p8 using @d
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
execute p8 using @d
-- expect-diff: open audit finding
show warnings
prepare p9 from 'select ?+1'
execute p9 using @v
-- expect-diff: open audit finding
show warnings
execute p9 using @v
-- expect-diff: open audit finding
show warnings
prepare p10 from 'select id from g where s=? and ?+1=13'
execute p10 using @h,@v
show warnings
execute p10 using @h,@v
show warnings
set @n=12
execute p1 using @n
show warnings
execute p1 using @v
