select @@sql_mode
create table t(id int primary key,v varbinary(20),l varchar(20) charset latin1,u varchar(20))
set sql_mode=''
insert into t values(1,x'3132ff','a','b'),(2,x'ff','c','d'),(3,x'2d352eff',x'3132ff','x'),(4,x'31ff32','1','2')
show warnings
select id,hex(cast(v as char)),hex(cast(v as char(2))),length(cast(v as char)) from t
-- expect-diff: open audit finding
show warnings
select id,hex(convert(v using utf8mb4)) from t
show warnings
select id,cast(v as signed),cast(v as unsigned),cast(v as decimal(10,2)),cast(v as double),v+0,v*2,v|0 from t
-- expect-diff: open audit finding
show warnings
select id,cast(l as signed),l+0,cast(l as decimal(10,1)),hex(cast(l as char)) from t
select cast(x'3132ff' as signed),x'3132ff'+0,cast(x'3132ff' as char),hex(cast(x'3132ff' as char))
-- expect-diff: open audit finding
show warnings
select cast(_binary'12\xff' as signed)
select cast(from_base64('MTL/') as signed),cast(from_base64('MTL/') as decimal(5,1)),cast(from_base64('MTL/') as double),cast(from_base64('MTL/') as unsigned),from_base64('MTL/')+0,cast(from_base64('MTL/') as time),cast(from_base64('MTL/') as year)
show warnings
create table n(id int primary key auto_increment,i int,u int unsigned,d decimal(10,2),f float,y year,t time,dt datetime)
-- expect-diff: open audit finding
insert into n(i) select v from t where id=1
-- expect-diff: open audit finding
insert into n(u) select v from t where id=1
insert into n(d) select v from t where id=1
-- expect-diff: open audit finding
insert into n(f) select v from t where id=1
-- expect-diff: open audit finding
insert into n(y) select v from t where id=1
-- expect-diff: open audit finding
insert into n(t) select v from t where id=1
-- expect-diff: open audit finding
insert into n(dt) select v from t where id=1
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select * from n
-- expect-diff: open audit finding
insert into n(i,u,d,f,y,t) values(x'3132ff',x'3132ff',x'3132ff',x'3132ff',x'3132ff',x'3132ff')
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select * from n
select id from t where v=12
select id from t where v>5
-- expect-diff: open audit finding
select id from t where v
-- expect-diff: open audit finding
select sum(v),avg(v),bit_or(v),max(v+0) from t
select id,if(v,1,0),v is true,not v,v and 1 from t
-- expect-diff: open audit finding
select id,json_type(cast(u as json)) from t
select id,cast(u as json) from t
select json_type('a')
select json_type(cast('a' as json))
-- expect-diff: open audit finding
select json_length(cast(u as json)) from t
select json_extract(u,'$') from t
-- expect-diff: open audit finding
select json_valid(u),json_type(u) from t
select concat(cast(u as json)) from t
select cast(u as json) is null from t where id=1
set tidb_enable_vectorized_expression=0
select id,cast(v as signed),cast(v as unsigned),cast(v as decimal(10,2)),cast(v as double),v+0,v*2,v|0 from t
-- expect-diff: open audit finding
select json_type(cast(u as json)) from t
