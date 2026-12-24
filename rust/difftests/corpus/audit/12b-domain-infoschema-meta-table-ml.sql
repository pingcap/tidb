create table b1 (id int primary key, a int, b varchar(10), c int, unique key ua(a))
create materialized view log on b1 (id, a, b)
show tables
insert into b1 values (1,1,'x',1),(2,2,'y',2),(3,3,'z',3)
update b1 set c=c+1
update b1 set b='q' where id=1
update b1 set id=10 where id=2
delete from b1 where id=3
insert into b1 values (1,9,'dup',1) on duplicate key update b='od'
insert into b1 values (1,9,'dup',1) on duplicate key update c=100
insert into b1 values (1,9,'dup',1) on duplicate key update id=77
replace into b1 values (77,2,'rep',1)
replace into b1 values (77,2,'rep',1)
insert ignore into b1 values (77,5,'ign',1),(78,6,'ok',1)
update b1 set a=a where id=78
begin
insert into b1 values (100,100,'t',1)
update b1 set a=101 where id=100
delete from b1 where id=100
rollback
insert into b1 select id+1000,a+1000,b,c from b1
update b1 t1 join b1 t2 on t1.id=t2.id set t1.b='j', t2.a=t2.a+5000 where t1.id=78
delete t1 from b1 t1 join b1 t2 on t1.id=t2.id where t2.id>1000
update b1 set b=b
select * from b1
select * from `$mlog$b1`
create table par (id int primary key)
create table chi (id int primary key, p int, foreign key (p) references par(id) on delete cascade on update cascade)
create materialized view log on chi (id, p)
insert into par values (1),(2),(3)
insert into chi values (1,1),(2,2),(3,3)
delete from par where id=1
update par set id=20 where id=2
select * from chi
select * from `$mlog$chi`
create table pb (id int, a int) partition by hash(id) partitions 3
create materialized view log on pb (id, a)
create table nb (a int, b int as (a+1) virtual, c int as (a+2) stored)
create materialized view log on nb (a, b, c)
create materialized view log on nb (a, c)
insert into nb(a) values (1),(2)
update nb set a=5 where a=1
delete from nb where a=2
select * from `$mlog$nb`
drop table nb
insert into `$mlog$nb` values (1,1,'I',1)
alter table b1 add column d int
alter table b1 drop column a
alter table b1 drop column c
alter table b1 modify column b varchar(20)
truncate table b1
show create table `$mlog$b1`
drop materialized view log on b1
show tables
