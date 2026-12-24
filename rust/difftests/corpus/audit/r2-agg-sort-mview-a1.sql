create table d(id int primary key, g int, a decimal(45,0), b decimal(30,30), f double, l varchar(10) charset latin1, e enum('x','y'), s set('p','q'), j json, bt bit(10), y year, u bigint unsigned)
insert into d values (1,1,999999999999999999999999999999999999999999999,0.999999999999999999999999999999,0,x'41',1,1,'1',1,2000,18446744073709551615),(2,1,999999999999999999999999999999999999999999999,0.999999999999999999999999999999,-0.0,x'ff41','y','q','-0.0',2,2001,1),(3,2,1,0.5,-0.0,null,null,null,null,null,null,null)
-- expect-diff: open audit finding
select sum(a+b) from d where g=1
-- expect-diff: open audit finding
select /*+ stream_agg() */ g,sum(a+b) from d group by g
-- expect-diff: open audit finding
select /*+ hash_agg() */ g,sum(a+b) from d group by g
-- expect-diff: open audit finding
select avg(a+b) from d where g=1
-- expect-diff: open audit finding
select id,sum(a+b) over (order by id) from d
-- expect-diff: open audit finding
select id,avg(a+b) over (order by id) from d
-- expect-diff: open audit finding
select sum(distinct a+b*id) from d where g=1
-- expect-diff: open audit finding
select max(a+b),min(a+b) from d
select sum(distinct f) from d where id>1
select sum(f) from d where id>1
select avg(distinct f) from d where id>1
select count(distinct f), sum(distinct f) from d
select f,count(*) from d group by f
-- expect-diff: open audit finding
select json_arrayagg(l) from d
-- expect-diff: open audit finding
select json_arrayagg(l) from d where id=2
-- expect-diff: open audit finding
select json_objectagg(l,1) from d where id=2
-- expect-diff: open audit finding
select json_objectagg(id,l) from d where id=2
select json_arrayagg(e) from d
select json_arrayagg(s) from d
select json_arrayagg(bt),json_arrayagg(y),json_arrayagg(u) from d
select json_objectagg(id,e) from d
select json_objectagg(e,id) from d where id=1
select json_objectagg(bt,id) from d where id=1
select max(bt),min(bt),max(y),min(y),max(e),min(e),max(s),min(s) from d
select id,max(bt) over(order by id rows between 1 preceding and current row) from d
select id,max(e) over(order by id rows between 1 preceding and current row),min(s) over(order by id rows between 1 preceding and current row) from d
select var_pop(bt),stddev_samp(bt),var_pop(e),sum(e),avg(s) from d
select approx_percentile(bt,50),approx_percentile(y,50),approx_percentile(e,50),approx_percentile(u,50) from d
select approx_percentile(j,50) from d
select max(null),min(null),sum(null),avg(null),count(null) from d
select max(0x41),min(b'101') from d
select bit_or(l),bit_and(e),bit_xor(s) from d
select id,lead(id,18446744073709551615) over (order by id) from d
select id,lead(id,1,'abc') over (order by id) from d
select id,lead(id,1,2.7) over (order by id) from d
select id,lag(e,1,'x') over (order by id) from d
select id,lag(e,1,'zz') over (order by id) from d
select id,lag(s,1,'p') over (order by id),lag(bt,1,3) over (order by id),lag(y,1,1999) over (order by id) from d
select id,lag(j,1,'{}') over (order by id) from d
select id,first_value(e) over (order by id),last_value(s) over (order by id),nth_value(bt,2) over (order by id) from d
select id,ntile(18446744073709551615) over (order by id) from d
select id,lag(f,1,1) over (order by id),lag(a,1,'1.5') over (order by id) from d
