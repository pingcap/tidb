create table w(id int primary key, dt datetime(6), d date, tm time(3), y year, s varchar(20) collate utf8mb4_general_ci, sb varchar(20) collate utf8mb4_bin, e enum('b','a','c'), st set('b','a','c'), j json, dec1 decimal(30,10), f float, dbl double, bi bigint unsigned, bt bit(8), bin varbinary(10))
insert into w values (1,'2020-01-01 00:00:00.000001','2020-01-01','10:00:00.001',2020,'a','a','b','b','1',1.0000000001,1.1,1.1,18446744073709551615,b'1','a'),(2,'2020-01-01 00:00:00.000002','2020-01-02','10:00:00.002',2021,'A','A','a','a','2',1.0000000002,1.2,1.2,18446744073709551614,b'10','A'),(3,'2020-01-01 00:00:00.000002','2020-01-02','-10:00:00.002',2021,'b','b','c','c','"x"',1.0000000002,1.2,1.2,1,b'11','b'),(4,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null)
select id, sum(id) over (order by dt) from w order by id
select id, sum(id) over (order by d desc) from w order by id
select id, sum(id) over (order by tm) from w order by id
select id, sum(id) over (order by y) from w order by id
select id, sum(id) over (order by s) from w order by id
select id, sum(id) over (order by sb) from w order by id
select id, sum(id) over (order by e) from w order by id
select id, sum(id) over (order by st) from w order by id
select id, sum(id) over (order by j) from w order by id
select id, sum(id) over (order by dec1) from w order by id
select id, sum(id) over (order by f) from w order by id
select id, sum(id) over (order by bi) from w order by id
select id, sum(id) over (order by bt) from w order by id
select id, sum(id) over (order by bin) from w order by id
select id, sum(id) over (order by dt range interval 1 microsecond preceding) from w order by id
select id, sum(id) over (order by dt desc range interval 1 microsecond preceding) from w order by id
select id, sum(id) over (order by dt range between interval 1 microsecond following and interval 2 microsecond following) from w order by id
select id, sum(id) over (order by d range between interval 1 day preceding and interval 1 day following) from w order by id
select id, sum(id) over (order by d range between interval 1 second preceding and interval 1 second following) from w order by id
select id, sum(id) over (order by tm range between interval 1 second preceding and interval 1 second following) from w order by id
select id, sum(id) over (order by y range between 1 preceding and current row) from w order by id
select id, sum(id) over (order by dec1 range between 0.0000000001 preceding and current row) from w order by id
select id, sum(id) over (order by f range between 0.1 preceding and current row) from w order by id
select id, sum(id) over (order by dbl range between 0.1 preceding and current row) from w order by id
select id, sum(id) over (order by bi range between 1 preceding and current row) from w where id<>3 order by id
select id, sum(id) over (order by bi range between 5 preceding and current row) from w order by id
select id, sum(id) over (order by bi range between current row and 5 following) from w order by id
select id, sum(id) over (order by bt range between 1 preceding and current row) from w order by id
select id, sum(id) over (order by e range between 1 preceding and current row) from w order by id
select id, sum(id) over (order by s range between 1 preceding and current row) from w order by id
select id, sum(id) over (order by id range between '1' preceding and current row) from w order by id
select id, sum(id) over (order by id range between -1 preceding and current row) from w order by id
select id, sum(id) over (order by id range between null preceding and current row) from w order by id
select id, sum(id) over (order by id range between id preceding and current row) from w order by id
select id, sum(id) over (order by id range between 1+1 preceding and current row) from w order by id
select id, sum(id) over (order by id rows between 1.5 preceding and current row) from w order by id
select id, sum(id) over (order by id rows between 1+1 preceding and current row) from w order by id
select id, sum(id) over (order by id rows between '1' preceding and current row) from w order by id
select id, sum(id) over (order by id, d range between 1 preceding and current row) from w order by id
select id, sum(id) over (range between 1 preceding and current row) from w order by id
select id, sum(id) over (range between current row and unbounded following) from w order by id
select id, sum(id) over (order by null) from w order by id
select id, sum(id) over (partition by null order by null, id) from w order by id
select id, sum(id) over (order by id range between interval null day preceding and current row) from w order by id
select id, sum(id) over (order by 1) from w order by id
select id, row_number() over (order by 2 desc, id desc), y from w order by id
select id, sum(id) over (partition by 2) from w order by id
select id, sum(id) over (order by id groups 1 preceding) from w
select id, sum(distinct id) over (order by id) from w
select id, nth_value(id,2) from last over (order by id) from w
select id, lead(id) ignore nulls over (order by id) from w
select id, sum(id) over (w1 rows 1 preceding), avg(id) over w2 from w window w1 as (partition by d), w2 as (w1 order by id) order by id
select id, sum(id) over (w1 partition by id) from w window w1 as (order by id)
select id, sum(id) over (w1 order by id) from w window w1 as (order by id)
select id, sum(id) over (w1) from w window w1 as (rows 1 preceding)
select id from w window w1 as (w2), w2 as (w1)
select id from w window w1 as (w9)
select id from w window w1 as (order by nosuch)
select id from w window w1 as (order by id range between 1 following and 1 preceding)
-- expect-diff: open audit finding
select id from w window w1 as (), W1 as ()
select rank() over w1, dense_rank() over w1, ntile(2) over w1, cume_dist() over w1, percent_rank() over w1, lead(id,1,99) over w1, lag(id,2,s) over w1, nth_value(id,2) over w1, id from w window w1 as (order by dt) order by id
select ntile(0) over (order by id) from w
select nth_value(id,0) over (order by id) from w
select lead(id,-1) over (order by id) from w
select ntile(null) over (order by id) from w
select sum(count(*)) over (order by d), d, count(*) from w group by d order by d
select sum(id) over (order by max(id)) from w
select sum(max(id)) over () from w
select id, sum(id) over (order by id) s from w group by id having s > 3
select id, sum((select count(*) from w w2 where w2.id<=w.id)) over (order by id) from w order by id
select id, sum(id) over (order by (select max(id) from w)) from w order by id
