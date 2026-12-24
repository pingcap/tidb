create table p (id int auto_increment, a int, primary key(id) nonclustered) partition by hash(id) partitions 1
create table n (id int auto_increment, a int, primary key(id) nonclustered)
insert into p(a) values (1),(2)
insert into n(a) values (1),(2),(3),(4),(5)
insert into n(id,a) values (100000,6)
insert into n(a) values (7)
select * from n
alter table p exchange partition p0 with table n
select * from p
select * from n
insert into p(a) values (10)
insert into p(a) values (11)
insert into n(a) values (12)
insert into n(a) values (13)
select * from p
select * from n
show table p next_row_id
show table n next_row_id
create table p2 (id bigint auto_random(5) primary key, a int) partition by hash(id) partitions 1
create table n2 (id bigint auto_random(5) primary key, a int)
insert into p2(a) values (1),(2)
insert into n2(a) values (1),(2),(3),(4),(5),(6)
alter table p2 exchange partition p0 with table n2
insert into p2(a) values (1),(2),(3)
select count(*), max(id & ((1<<58)-1)) from p2
select count(*), max(id & ((1<<58)-1)) from n2
create table p3 (a int) partition by hash(a) partitions 1
create table n3 (a int)
insert into p3 values (1),(2)
insert into n3 values (1),(2),(3),(4),(5),(6)
alter table p3 exchange partition p0 with table n3
insert into p3 values (7),(8),(9)
insert into n3 values (7),(8),(9)
