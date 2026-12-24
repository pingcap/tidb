create table u(id int primary key, `x.a` int, a int, key ka(a))
insert into u values(1,9,1),(3,7,3),(5,5,5),(7,1,7)
begin
insert into u values(4,4,4),(2,8,2),(8,0,8)
select `x.a`,a from u use index(ka) where a>0 order by a desc limit 4
rollback
create table w(id int primary key, b int, a int, key ka(a))
insert into w values(1,9,1),(3,7,3),(5,5,5),(7,1,7)
begin
insert into w values(4,4,4),(2,8,2),(8,0,8)
select b,a from w use index(ka) where a>0 order by a desc limit 4
rollback
