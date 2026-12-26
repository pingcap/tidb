create table lp (a int primary key, b int, key(b));
insert into lp values (1,1),(2,2),(3,3);
begin pessimistic;
explain analyze insert into lp values (5,5);
explain analyze update lp set b=b+1 where a=1;
explain analyze delete from lp where a=2;
commit;
explain analyze insert into lp values (6,6);
