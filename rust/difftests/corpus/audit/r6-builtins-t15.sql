create table g(id int primary key, bt bit(40), b1 bit(1), vb varbinary(20), i int, r varchar(100))
insert into g values(1,x'0102030405',b'1',x'00000000000000000000ffff01020304',7,null),(2,b'110001',b'0',x'ff80',8,null)
select hex(concat(any_value(bt))),hex(any_value(bt)),hex(concat(bt)),length(any_value(bt)) from g
select @a:=bt,@b:=b1 from g where id=2
select @a,hex(@a),@b,hex(@b),@a+0
select @c:=bt+0 from g where id=2
select @c
select @d:=x'31',@e:=b'110001'
select @d,@d+0,@e,@e+0,hex(@d)
set @f=x'31'
select @f,@f+0,hex(@f)
set @f=b'110001'
select @f,@f+0,hex(@f)
select (@x:=x'3132')+1,(@x:=x'3132')*2,concat(@x:=x'3132')
update g set i=(@y:=x'3132')+0 where id=1
select id,i,@y from g
update g set r=(@y:=bt) where id=2
select id,r,@y from g
select (@z:=vb)+0,(@z:=bt)+0 from g
select inet6_ntoa(x'6ccd780cbaba102695645b8c656024db'),is_ipv4_mapped(x'00000000000000000000ffff01020304'),is_ipv4_compat(x'00000000000000000000000001020304'),inet6_ntoa(x'ff808080'),inet6_ntoa(x'01020304')
select inet6_ntoa(cast(x'6ccd780cbaba102695645b8c656024db' as binary)),is_ipv4_mapped(cast(x'00000000000000000000ffff01020304' as binary)),is_ipv4_mapped(unhex('00000000000000000000ffff01020304')),is_ipv4_mapped(inet6_aton('::ffff:1.2.3.4')),inet6_ntoa(inet6_aton('fe80::1'))
prepare p from 'select inet6_ntoa(?),is_ipv4_mapped(?)'
set @m=x'00000000000000000000ffff01020304'
execute p using @m,@m
insert into g(id,r) values(9,inet6_ntoa(x'6ccd780cbaba102695645b8c656024db')),(10,is_ipv4_mapped(x'00000000000000000000ffff01020304'))
select id,r from g
select id from g where is_ipv4_mapped(vb)
select inet6_ntoa(vb),is_ipv4_mapped(vb) from g where id=1
