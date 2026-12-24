create table t(id int primary key)
insert into t values(1)
create table r(id int primary key, s varchar(20))
prepare w from 'insert into r(id,s) select id+?,? from t where id=1'
set @z=0,@d=1.25
execute w using @z,@d
set @z=10,@d=1.5
execute w using @z,@d
