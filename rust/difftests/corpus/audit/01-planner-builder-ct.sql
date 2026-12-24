create table t(a int primary key,b int,key(b))
insert into t values(1,1),(2,2)
prepare s from 'select * from t where a>?'
prepare g from 'select * from t where a=?'
prepare j from 'select count(*) from t x join t y on x.b=y.b where x.a>?'
prepare u from 'update t set b=b+? where a=1'
set @z=0,@o=1
execute s using @z
execute g using @o
alter table t cache
execute s using @z
execute s using @z
execute g using @o
execute j using @z
execute u using @o
execute g using @o
execute s using @z
begin
execute u using @o
execute g using @o
execute s using @z
execute j using @z
rollback
execute s using @z
alter table t nocache
execute s using @z
execute s using @z
execute u using @o
execute s using @z
create table p(a int primary key)
create table c(a int primary key,p int,foreign key(p) references p(a) on delete cascade on update cascade)
insert into p values(1),(2)
prepare ic from 'insert into c values(?,?)'
prepare dp from 'delete from p where a=?'
prepare up from 'update p set a=a+? where a=?'
set @t=2,@h=100
execute ic using @o,@o
execute ic using @t,@t
execute ic using @h,@h
execute up using @h,@t
select * from c
execute dp using @o
execute dp using @o
select * from c
set foreign_key_checks=0
execute ic using @o,@o
execute dp using @h
select * from c
set foreign_key_checks=1
execute ic using @h,@o
alter table c drop foreign key fk_1
execute ic using @h,@o
set @m=102
execute dp using @m
select * from c
select * from p
lock tables t read
execute s using @z
execute u using @o
unlock tables
