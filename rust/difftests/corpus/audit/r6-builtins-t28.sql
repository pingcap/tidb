create table t(id int primary key,e enum('a','b'),b bit(8),d datetime(3),f float)
insert into t values(1,'b',x'31','2024-01-02 03:04:05.123',1.1)
create table r(id int primary key auto_increment,i double,s varchar(40),j json,k varchar(40))
set @e=(select e from t),@b=(select b from t),@d=(select d from t),@j=cast('"q"' as json),@dd=date'2024-01-02',@tt=time'01:02:03'
prepare p from 'insert into r(i,s,j,k) values(?+0,?,json_array(?),concat(?,"z"))'
execute p using @e,@e,@e,@e
execute p using @b,@b,@b,@b
execute p using @d,@d,@d,@d
execute p using @tt,@tt,@tt,@tt
execute p using @dd,@dd,@dd,@dd
execute p using @j,@j,@j,@j
insert into r(i,s,j,k) values(@e+0,@e,json_array(@e),concat(@e,'z'))
select i,hex(s),j,hex(k) from r
prepare u from 'update r set i=?+0,s=? where id=1'
execute u using @e,@e
execute u using @j,@j
select i,s from r where id=1
prepare q from 'select id from t where d>?'
execute q using @dd
prepare q from 'delete from t where e=?'
execute q using @e
prepare q from 'delete from t where d>?'
execute q using @dd
select count(*) from t
