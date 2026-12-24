create table a(x int,y int,z decimal(10,2))
insert into a values(249999,100000,5.55),(1,3,1),(2,3,2.5)
create table u(id int primary key auto_increment,v int unsigned,s int,b bigint unsigned,ti tinyint unsigned)
insert into u(v) select x/y from a
insert into u(s) select x/y from a
insert into u(b) select x/y from a
insert into u(ti) select x/y from a
select * from u
select cast(x/y as unsigned),cast(x/y as signed),x/y from a
select round(x/y),floor(x/y+0.5),x/y=2.5,x/y>2.4999 from a
select cast(x/y as char),concat(x/y),x/y*10000 from a
create table e(c varchar(100),d decimal(20,2),f float,db double)
insert into e select x/y,x/y,x/y,x/y from a
select * from e
update a set x=x/y
select * from a
update a set z=x/7,y=z*3
select * from a
-- expect-diff: open audit finding
insert into u(s) values('1e-99999999999999999999')
insert into u(s) values('1e99999999999999999999')
-- expect-diff: open audit finding
insert into u(v) values('1e-99999999999999999999')
insert into u(s) values('1e-9223372036854775807')
