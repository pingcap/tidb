set timestamp=1.000001
set timestamp=1700000000.123456
set timestamp=1700000000.000007
set timestamp=1700000000.999999
set timestamp=1.1
set timestamp=0.000001
set timestamp=100.3
set timestamp=1700000001.5
set timestamp=1700000000.65
set timestamp=12345.678901
create table t(a int, b int, v varchar(10))
insert into t values(1,1,'1'),(1,2,'1'),(2,3,'q')
prepare p from 'select l.a from t l left join t r on l.a=r.b where r.a>? or ?'
prepare q from 'select l.a from t l left join t r on l.a=r.b where r.a+? is null or ?'
prepare w from 'select l.a from t l left join t r on l.a=r.b where (r.a>? and r.a<9) or ?'
set @x=0,@y=1,@z=0,@n=null
execute p using @x,@z
execute p using @x,@z
execute p using @x,@y
execute p using @x,@n
execute q using @x,@z
execute q using @x,@z
execute q using @x,@y
execute w using @x,@z
execute w using @x,@z
execute w using @n,@y
execute w using @n,@z
