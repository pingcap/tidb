create table h(id int primary key,`x.a` int, a int, b int, key ka(a), key kx(`x.a`), key kb(b,a))
insert into h values(1,50,10,1),(2,40,20,2),(3,30,30,1),(4,20,40,2),(5,10,50,1)
begin
insert into h values(6,25,25,1),(7,45,5,2),(8,5,45,1)
select /*+ use_index(h,ka) */ a from h where a>0 order by a
select /*+ use_index(h,ka) */ a,`x.a` from h where a>0 order by a
select /*+ use_index(h,ka) */ `x.a`,a from h where a>0 order by a limit 3
select /*+ use_index(h,kx) */ `x.a`,a from h where `x.a`>0 order by `x.a` limit 3
select /*+ use_index(h,kx) */ `x.a` from h where `x.a`>0 order by `x.a` limit 3
select /*+ use_index(h,kx) */ `x.a`,a from h where `x.a`>0 order by `x.a` desc limit 3
select /*+ use_index(h,kb) */ `x.a`,a,b from h where b=1 order by a limit 3
select /*+ use_index(h,ka) stream_agg() */ a,count(*) from h group by a order by a
select /*+ use_index(h,ka) stream_agg() */ a,max(`x.a`) from h where a>0 group by a
select /*+ use_index(h,kx) stream_agg() */ `x.a`,max(a) from h where `x.a`>0 group by `x.a`
select /*+ merge_join(x,y) use_index(x,ka) use_index(y,ka) */ x.a,x.`x.a`,y.id from h x join h y on x.a=y.a order by x.a
select /*+ merge_join(x,y) use_index(x,kx) use_index(y,kx) */ x.a,x.`x.a`,y.id from h x join h y on x.`x.a`=y.`x.a` order by x.a
select max(a) from h
select min(a) from h
select max(`x.a`) from h
select min(`x.a`) from h
update h set b=100 where `x.a`=25
select * from h where `x.a`=25
rollback
create table g(`x.a` int, a int, v int as (a+1), w int as (`x.a`+1), key(v), key(w))
begin
insert into g(`x.a`,a) values(1,10),(2,20)
select * from g where v>0
select v,w,a from g where w>0 order by w
select /*+ use_index(g,v) */ v from g where v>0 order by v
select `x.a`,`g`.`x.a`,g.a from g order by `x.a`
commit
select * from (select `x.a` from g) z
select z.`x.a` from (select * from g) z order by z.a
create table n(`a.b` int, `b` int, `c` int, unique key(`a.b`), key(b))
insert into n values(1,3,1),(2,2,2),(3,1,3)
insert into n values(1,9,9) on duplicate key update b=values(`a.b`)+c
select b,`a.b` from n where `a.b`=1
select * from n natural join (select 2 `a.b`) z
select * from n join n m using(`a.b`) order by 1
select `a.b`,sum(b) from n group by `a.b` having `a.b`>1 order by `a.b` desc
