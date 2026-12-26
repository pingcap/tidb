create temporary table l(id int primary key, b int, key(b))
insert into l values(1,1)
create table n(id int primary key)
select sleep(0.5)
set @s=now(3)
set tidb_snapshot=@s
select * from l
select * from l where id=1
select * from l where id in (1,2)
select b from l use index(b)
explain select * from l
set tidb_snapshot=''
select * from l
create table a(a int, c int)
insert into a values(1,1)
select 1/0, cast('1x' as signed), c+1 from a into outfile '/private/tmp/a06of'
create table u(a int primary key)
insert into u select a from a into outfile '/private/tmp/a06of2'
replace into u select a from a into outfile '/private/tmp/a06of2'
insert into u (select a from a into outfile '/private/tmp/a06of2')
insert into u values(9)
insert into u select a from a into outfile '/private/tmp/a06of2' on duplicate key update a=5
explain insert into u select a from a into outfile '/private/tmp/a06of2'
insert into u select a from a union select a from a into outfile '/private/tmp/a06of2'
create table z as select a from a into outfile '/private/tmp/a06of2'
select * from u
explain select * from a into outfile '/private/tmp/a06of3'
select * from a tablesample regions()
select _tidb_commit_ts from a tablesample regions()
create view vw as select * from a
create sequence sq
split table vw between (0) and (100) regions 4
split table sq between (0) and (100) regions 4
split table vw by (1)
create table pfk(id int primary key)
create table cfk(id int, pid int, foreign key(pid) references pfk(id))
desc cfk
create table cfk2(id int, pid int, constraint x foreign key(pid) references pfk(id))
desc cfk2
create table cfk3(id int, pid int, p2 int, foreign key(pid) references pfk(id), key k(pid))
desc cfk3
create table pfk2(a int, b int, key(a,b))
create table cfk4(id int, a int, b int, foreign key(a,b) references pfk2(a,b))
desc cfk4
create table cfk5(id int, pid int, key(pid), foreign key(pid) references pfk(id))
desc cfk5
select column_name,column_key from information_schema.columns where table_schema='zr' and table_name like 'cfk%' order by table_name,ordinal_position
show create table cfk
create table cl like cfk
desc cl
alter table cfk add column q int
desc cfk
