create table e(a int, b int, c int, d int, f int, key ke((a+1)), key pf(d))
insert into e values(1,1,1,1,7),(2,2,2,2,null)
alter table e drop index ke
update e set f=null where a=1
update e set f=9 where a=2
select * from e
admin check table e
