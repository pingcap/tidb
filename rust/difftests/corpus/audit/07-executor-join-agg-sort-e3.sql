create table s(a int, b int, c varchar(10), d double, key(b))
insert into s values(1,2,'A',1.5),(2,0,'b',2.5)
explain select sum(d*1e308) from s
explain select * from s x where cast(x.c as json)>1
