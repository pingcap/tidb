create table t(id int primary key, a int, b int, key(a))
insert into t values(1,1,1),(2,2,2),(3,3,3)
create table r(id int primary key, s varchar(20), u varchar(20) as (concat(s,'x')))
prepare w from 'insert into r(id,s) select id+?,? from t where id=1'
set @d=1.25,@z=0
execute w using @z,@d
set @d=1.5,@z=10
execute w using @z,@d
prepare w from 'select id from t where concat(?,a)="1.51"'
set @d=1.25
execute w using @d
set @d=1.5
execute w using @d
prepare w from 'update r set s=? where id=1'
set @d=1.25
execute w using @d
set @d=1.5
execute w using @d
select s from r where id=1
prepare w from 'select id,json_array(?),length(?),hex(?) from t where id<3'
set @d=1.25
execute w using @d,@d,@d
set @d=1.5
execute w using @d,@d,@d
prepare w from 'select id,? x from t where id<3'
set @d=time'01:02:03.456'
execute w using @d
set @d=time'01:02:03'
execute w using @d
set @d=timestamp'2020-01-01 01:02:03.456'
execute w using @d
set @d=timestamp'2020-01-01 01:02:03'
execute w using @d
set @d=1.5e0
execute w using @d
set @d=1e20
-- expect-diff: open audit finding
execute w using @d
set @d=5
execute w using @d
set @d=18446744073709551615
execute w using @d
set @d=5
execute w using @d
set @d='abc'
execute w using @d
set @d='a'
execute w using @d
set @d=null
execute w using @d
set @d=x'41'
execute w using @d
prepare w from 'select id,? x from t where id<3 union all select id,? from t where id<3 order by 1,2'
set @d=1.25,@e=1
-- expect-diff: open audit finding
execute w using @d,@e
set @d=1.5,@e=1
-- expect-diff: open audit finding
execute w using @d,@e
create table z(d decimal(20,10))
prepare w from 'select ifnull(?,1), coalesce(?,id), if(id=1,?,2), greatest(?,id), case when id>0 then ? end, abs(?), round(?), -? from t where id=1'
set @d=1.2345
execute w using @d,@d,@d,@d,@d,@d,@d,@d
set @d=1.5
execute w using @d,@d,@d,@d,@d,@d,@d,@d
