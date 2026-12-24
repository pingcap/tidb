set @@time_zone='America/New_York'
create table v1 (id int primary key auto_increment, v vector(3) not null, w vector not null)
-- expect-diff: open audit finding
insert ignore into v1 (v,w) values (null,null)
insert ignore into v1 (v) values ('[1,2,3]')
-- expect-diff: open audit finding
insert ignore into v1 (v,w) values ('[1,2]','[1]')
-- expect-diff: open audit finding
show warnings
set sql_mode=''
-- expect-diff: open audit finding
insert into v1 (v,w) values (null,'[1]'),('[1,2,3]',null)
-- expect-diff: open audit finding
show warnings
insert into v1 (id) values (10)
show warnings
insert into v1 (v,w) values ('[1,2,3]','[1]')
-- expect-diff: open audit finding
update v1 set v=null
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id,v,w from v1
set sql_mode=default
-- expect-diff: open audit finding
update ignore v1 set v=null
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id,v,w from v1
create table ts1 (id int primary key auto_increment, a timestamp, b datetime, c date)
insert into ts1(a) values ('2024-03-10 02:30:00')
insert ignore into ts1(a) values ('2024-03-10 02:30:00')
show warnings
insert ignore into ts1(a,b,c) values ('2024-02-30 02:30:00','2024-02-30 02:30:00','2024-02-30')
show warnings
insert ignore into ts1(a,b,c) values ('2024-00-10 02:30:00','2024-00-10 02:30:00','2024-00-10')
show warnings
insert ignore into ts1(a,b,c) values ('1960-01-01','0000-00-00','0000-00-00')
show warnings
insert ignore into ts1(a,b,c) values ('0000-00-00','xx','12')
show warnings
insert ignore into ts1(a,b,c) values (0,0,0)
show warnings
insert into ts1(a) values ('1960-01-01')
insert into ts1(a) values (0)
insert into ts1(b) values (0)
insert into ts1(b) values ('2024-00-10')
insert into ts1(c) values ('2024-02-31')
update ignore ts1 set a='2024-02-30', b='2024-02-30', c='x'
show warnings
select * from ts1
set sql_mode='STRICT_TRANS_TABLES'
insert into ts1(a) values (0)
insert into ts1(b) values (0)
insert into ts1(c) values ('0000-00-00')
insert into ts1(b,c) values ('2024-00-10','2024-10-00')
insert into ts1(a) values ('2024-00-10')
insert into ts1(a) values ('2024-02-30')
insert into ts1(a) values ('2024-03-10 02:30:00')
insert into ts1(b) values ('2024-02-30')
set sql_mode='NO_ZERO_DATE,NO_ZERO_IN_DATE'
insert into ts1(a,b,c) values (0,0,0)
show warnings
insert into ts1(a,b,c) values ('2024-02-30 02:30:00','2024-02-30 02:30:00','2024-02-30')
show warnings
insert into ts1(a,b,c) values ('2024-00-10 02:30:00','2024-00-10 02:30:00','2024-00-10')
show warnings
insert into ts1(a) values ('2024-03-10 02:30:00')
show warnings
set sql_mode='ALLOW_INVALID_DATES'
insert into ts1(a,b,c) values ('2024-02-30 02:30:00','2024-02-30 02:30:00','2024-02-30')
show warnings
insert into ts1(a) values ('2024-03-10 02:30:00')
show warnings
set sql_mode='ALLOW_INVALID_DATES,STRICT_TRANS_TABLES'
insert into ts1(a) values ('2024-02-30 02:30:00')
insert into ts1(b,c) values ('2024-02-30 02:30:00','2024-02-30')
select * from ts1
create table s1 (a char(5), b binary(5), c varchar(3), d char(4) charset ascii, e varchar(5) charset gbk, f enum('a','b') not null, g set('a','b') not null, h json not null, i bit(3) not null, j year not null, k decimal(4,2) not null, l time(2) not null)
set sql_mode=''
insert into s1 values ('a  ','a  ','a     ','é','中é',null,null,null,null,null,null,null)
-- expect-diff: open audit finding
show warnings
insert into s1 values ('abcdefg','abcdefg','a b  c','abcdefg','中中中中中中中',5,8,null,9,1800,1000,'900:00:00')
insert into s1 values ('abcdefg','abcdefg','a b  c','abcdefg','中中中中中中中',5,8,'1',9,1800,1000,'900:00:00')
show warnings
insert into s1 (a) values (x'ff61')
-- expect-diff: open audit finding
show warnings
insert into s1 () values ()
show warnings
insert into s1 (f,g) values ('x','a,x'),('','')
show warnings
-- expect-diff: open audit finding
select hex(a),hex(b),hex(c),hex(d),hex(e),f,g,h,i+0,j,k,l from s1
set sql_mode=default
insert into s1 (a) values ('x')
-- expect-diff: open audit finding
insert into s1 values ('a','b','c','é','x','a','a','1',1,2000,1,'1')
insert into s1 values ('a','b','c','x','é','a','a','1',1,2000,1,'1')
-- expect-diff: open audit finding
insert into s1 values (x'ff61','b','c','x','x','a','a','1',1,2000,1,'1')
insert into s1 values ('a','b','c','x','x','c','a','1',1,2000,1,'1')
insert into s1 values ('a','b','c','x','x','a','c','1',1,2000,1,'1')
insert into s1 values ('a','b','c','x','x','a','a','{',1,2000,1,'1')
insert into s1 values ('a','b','c','x','x','a','a','1',10,2000,1,'1')
insert into s1 values ('a','b','c','x','x','a','a','1',1,1800,1,'1')
insert into s1 values ('a','b','c','x','x','a','a','1',1,2000,1000,'1')
insert into s1 values ('a','b','c','x','x','a','a','1',1,2000,'1x','1')
insert into s1 values ('a','b','c','x','x','a','a','1',1,2000,1,'zz')
insert into s1 values ('a','bbbbbb','c','x','x','a','a','1',1,2000,1,1)
insert into s1 values ('a','bb','c   d','x','x','a','a','1',1,2000,1,1)
