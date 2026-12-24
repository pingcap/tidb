create table a(x int,y int)
insert into a values(249999,100000)
create table u(v int unsigned)
insert into u select x/y from a
select v from u
