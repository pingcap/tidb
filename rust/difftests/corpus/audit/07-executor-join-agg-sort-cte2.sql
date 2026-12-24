create table r(a int,b varchar(20))
insert into r with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,m from c
select a,b,length(b),hex(b) from r
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select count(m),max(m),hex(max(m)) from c
with recursive c(n,m) as (select 1,null union all select n+1,'ab' from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,'ab' from c where n<3) select n,hex(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,1.5 from c where n<3) select n,hex(m) from c
with recursive c(n,m) as (select 1,null union all select n+1,1.5 from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,1e0 from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,date'2024-01-02' from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,null from c where n<3) select n,m from c
-- expect-diff: open audit finding
with recursive c(n,m) as (select 1,null union select n+1,n from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,null union all select n+1,m from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,cast(null as signed) union all select n+1,n from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,'' union all select n+1,'ab' from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,'a' union all select n+1,n+12345 from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,1 union all select n+1,'x' from c where n<3) select n,m from c
with recursive c(n,m) as (select 1,1 union all select n+1,2.75 from c where n<3) select n,m from c
create table r2 as select 1
create view vv as with recursive c(n,m) as (select 1,null union all select n+1,n from c where n<3) select n,m from c
-- expect-diff: open audit finding
desc vv
select null union all select 5
select 1,null union all select 2,'abc'
