create table g(a int, d int, key ke((a+1)))
alter table g add column f int
create table h(a int, d int, f int, key pf(d) where f is not null, key ke((a+1)))
insert into h values(1,1,7),(2,2,null),(3,3,3)
alter table h drop index ke
update h set f=null where a=1
update h set f=9 where a=2
select a,d,f from h
select /*+ use_index(h,pf) */ a,d,f from h where f is not null and d>0
admin check table h
