create table t1(id int primary key auto_increment, j json, v vector(3), a varchar(5) charset ascii, l varchar(5) charset latin1, g varchar(5) charset gbk, u8 varchar(5) charset utf8)
insert ignore into t1(j) values (x'61')
show warnings
insert ignore into t1(v) values ('[1,2]')
show warnings
insert ignore into t1(v) values ('abc')
show warnings
insert ignore into t1(a) values ('中')
-- expect-diff: open audit finding
show warnings
insert ignore into t1(l) values ('中')
show warnings
insert ignore into t1(g) values ('😀')
-- expect-diff: open audit finding
show warnings
insert ignore into t1(u8) values ('😀')
-- expect-diff: open audit finding
show warnings
insert ignore into t1(j) select x'61'
show warnings
insert ignore into t1(v) select '[1,2]'
show warnings
insert ignore into t1(j,a) values ('{',1),('[1]',2),('{}',3)
show warnings
select * from t1
insert into t1(id,j) values (100,'[1]')
update ignore t1 set j='{' where id=100
show warnings
update ignore t1 set v='[1]' where id=100
show warnings
insert ignore into t1(id,j) values (100,'[2]') on duplicate key update j='{'
show warnings
insert ignore into t1(id,j) values (101,'[2') on duplicate key update j='{'
show warnings
select * from t1 where id>=100
set sql_mode=''
insert into t1(j) values ('{')
insert into t1(v) values ('[1]')
insert into t1(a) values ('中')
-- expect-diff: open audit finding
show warnings
update t1 set j='{' where id=100
set sql_mode=default
create table t2(id int primary key, j json, f double, d decimal(10,2), s varchar(10) collate utf8mb4_general_ci, e enum('a','b'), dt datetime(3), vv vector)
insert into t2 values(1,'1',0,1.10,'abc','a','2020-01-01 00:00:00.000','[1,2]')
update t2 set j='1.0' where id=1
select row_count()
select * from t2
update t2 set f=-0e0 where id=1
select row_count()
select * from t2
update t2 set d=1.1 where id=1
select row_count()
update t2 set s='ABC' where id=1
select row_count()
update t2 set s='ABC ' where id=1
select row_count()
update t2 set j='{"a":1,"b":2}' where id=1
select row_count()
update t2 set j='{"b":2,"a":1}' where id=1
select row_count()
update t2 set j='{"b":2.0,"a":1}' where id=1
select row_count()
select * from t2
replace into t2 values(1,'{"b":2,"a":1.0}',0,1.10,'ABC ','a','2020-01-01','[1,2]')
select row_count()
select * from t2
insert into t2 values(1,'1',0,1.10,'ABC ','a','2020-01-01','[1,2]') on duplicate key update j='{"b":2,"a":1}'
select row_count()
select * from t2
create table t3(a int primary key, j json, ts timestamp default '2020-01-01' on update current_timestamp)
insert into t3(a,j) values(1,'1')
update t3 set j='1.0'
select * from t3
insert into t3(a,j) values(1,'1') on duplicate key update j='1.0'
select * from t3
update t3, (select 1) x set j='1.0'
select * from t3
