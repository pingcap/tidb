create table e(x json,k int)
insert into e values('9007199254740993',5),('9007199254740992',6),('9007199254740992.0',7),('0',8),('-0.0',9),('1',10)
select k from e where x not in (select x from e where k=5)
select a.k,b.k from e a join e b on a.x<=>b.x
select a.k from e a where a.x in (select x from e)
create table r1(g int, x json)
insert into r1 values(0,'9007199254740993'),(0,'1'),(1,'9007199254740992'),(1,'1')
select x from r1 where g=0 intersect select x from r1 where g=1
create table v(x vector(2),k int)
insert into v values('[0,1]',1),('[-0,1]',2),('[1,1]',3)
select k from v where x not in (select x from v where k=1)
