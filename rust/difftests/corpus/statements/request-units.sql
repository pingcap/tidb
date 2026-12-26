-- compare-statements.py --ru: the request units of reads and writes
create table p1 (id int primary key, v int)
create table c1 (id int primary key, pid int, foreign key (pid) references p1(id))
create table n1 (id int primary key, v int, key(v))
insert into p1 values (1,1),(2,2),(3,3)
insert into n1 values (1,1),(2,2),(3,3)
insert into n1 values (8,8)
insert into c1 values (10,1)
insert into c1 values (11,1),(12,2)
update c1 set pid=2 where id=10
delete from p1 where id=3
update n1 set v=9 where id=8
delete from n1 where id=8
select * from n1 where id=1
select * from n1 where v=2
select count(*) from n1
begin
insert into n1 values (7,7)
update n1 set v=20 where id=2
update n1 set id=20 where id=2
insert into c1 values (70,1)
select * from n1 where v=7 for update
select * from n1 where id=1 for update
delete from n1
commit
