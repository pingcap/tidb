create table x(id int primary key, dc decimal(20,5), w decimal(65,30), b bit(12), d double)
insert into x values (1,99999.12345,99999999999999999999999999999999999.9,0,1e300),(2,99999.12345,1,1,1e300),(3,99999.12345,0,255,-1e300),(4,-2.5,0,4095,1)
-- expect-diff: open audit finding
select id,cast(dc as double),dc+0e0,cast(dc as double)=99999.12345e0,cast(w as double),w+0e0 from x
-- expect-diff: open audit finding
select var_pop(dc) from x where id<4
-- expect-diff: open audit finding
select id,var_pop(dc) over (order by id) from x
-- expect-diff: open audit finding
select var_pop(dc+0e0) from x where id<4
select sum(dc+0e0) from x where id<4
-- expect-diff: open audit finding
select id,var_pop(w) over (order by id) from x
-- expect-diff: open audit finding
select hex(group_concat(b order by b)),hex(group_concat(b order by b desc)) from x
-- expect-diff: open audit finding
select group_concat(id order by b) from x
select id from x order by b
-- expect-diff: open audit finding
select var_pop(d),stddev(d) from x
select var_pop(d)>1,var_pop(d)=0 from x
