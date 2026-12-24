create table k(a int, d int, key ke((a+1)))
alter table k add column f int, add column g int
insert into k values(1,1,7,1),(2,2,null,2),(3,3,3,3)
create table k2(a int, d int, x int as (a+1) virtual, f int, g int, key pf(d) where f is not null)
insert into k2(a,d,f,g) values(1,1,7,1),(2,2,null,2),(3,3,3,3)
alter table k2 drop column x
update k2 set f=null where a=1
update k2 set f=9 where a=2
update k2 set g=5 where a=3
select * from k2
select /*+ use_index(k2,pf) */ a,d,f from k2 where f is not null and d>0
admin check table k2
