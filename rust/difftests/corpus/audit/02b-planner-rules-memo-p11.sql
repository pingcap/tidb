create table u(a bigint unsigned, b int, c int, d date, dt datetime)
insert into u values(1,-5,1,'2020-02-29','2020-02-29'),(5,1,2,'2020-03-01','2020-03-01'),(0,0,3,null,null)
select c from u where a + b > 20
select a+b from u
select c from u where a + b > 20 or a = 7
select c from u where a - 7 > 1
select c from u where a + b > -1
select c from u where (a = 7 and a is null) or a + b > 20
select c from u where d = '2020-02-29' and d >= 20200301
select c from u where d >= 20200301
select c from u where d = '2020-02-29' and d >= '2020-03-01'
select c from u where dt = '2020-02-29' and dt >= 20200301
select c from u where d = '2020-02-29' and d not between '2020-03' and 20200301
select c from u where d = '2020-02-29' and d in (20200229)
select c from u where d = 20200229 and d in ('2020-02-29')
select c from u where d = '2020-2-29' and d < '2020-02-28'
select c from u where d = '2020-2-29' and d > '2020-03-28'
select c from u where d = '2020-2-29' and d = '2020-02-29'
