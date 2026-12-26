create table gn(a int primary key, b int, d int as (b) virtual, e int as (b+1) stored)
insert into gn(a,b) values(1,1),(2,2)
update gn set e=default
select * from gn
update gn set d=default
update gn set b=7, e=default where a=1
select * from gn
update gn x join gn y on x.a=y.a set x.d=default
update gn x join gn y on x.a=y.a set x.e=default
update gn x join gn y on x.a=y.a set x.e=default, y.b=9
select * from gn
update gn set e=default(e), b=1
select * from gn
insert into gn(a,b) values(1,3) on duplicate key update e=default
insert into gn(a,b) values(1,3) on duplicate key update e=default, b=4
select * from gn
explain update gn set e=default
create table ck(a int primary key, b int, check (b>0))
set global tidb_enable_check_constraint=1
create table ck2(a int primary key, b int, check (b>0))
insert into ck2 values(1,1)
insert ignore into ck2 values(2,-1) on duplicate key update b=5
insert ignore into ck2 values(1,1) on duplicate key update b=-5
insert ignore into ck2 values(3,3),(2,-1) on duplicate key update b=5
insert ignore into ck2 values(3,3),(2,-1)
select * from ck2
set global tidb_enable_check_constraint=0
create table w(a int, b int)
insert into w values(1,1),(2,2)
do 1
select found_rows()
select * from w
do 1
select found_rows()
select * from w
do 1/0
select found_rows()
select * from w
set @x=1
select found_rows()
select * from w
insert into w values(3,3)
select found_rows()
select * from w
update w set b=1 where a=3
select found_rows()
select * from w
begin
select found_rows()
select * from w
create table w9(a int)
select found_rows()
select * from w
use zr
select found_rows()
select * from w
prepare s from 'do 1'
select * from w
execute s
select found_rows()
select * from w
show tables like 'w9'
select found_rows()
select * from w
explain select 1
select found_rows()
select * from w
analyze table w
select found_rows()
select * from w
admin check table w
select found_rows()
show tables where 1/0 is null
show variables where 1/0 is null and variable_name='tidb_port'
show columns from w where 1/0 is null
show index from w where 1/0 is null
show status where 1/0 is null and variable_name='x'
show databases where 1/0 is null and `database`='zr'
show warnings where 1/0 is null
show create table w
show collation where 1/0 is null and id=46
show table status where 1/0 is null and name='zzz'
show processlist
