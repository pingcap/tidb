create table e(a int, d int, key ke((a+1)))
alter table e add column f int
-- expect-diff: open audit finding
alter table e add index pf(d) where f is not null
insert into e values(1,1,7),(2,2,null),(3,3,3)
select a,d,f from e where a=1
alter table e drop index ke
select a,d,f from e where a=1
select a,d,f from e where f is not null and d>0
insert into e values(4,4,4)
delete from e where a=4
