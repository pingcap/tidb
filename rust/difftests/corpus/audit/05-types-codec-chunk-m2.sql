create table t(id int primary key,a decimal(65,30),b decimal(65,30),x decimal(40,20),y decimal(40,20),n int)
insert into t values(1,5000000000,5.5,1234.12345678901234567891,98765.98765432109876543219,3),(2,100500000000,99.5,0.00000000000000000001,0.33333333333333333333,3),(3,1,3,1.00000000000000000001,1.00000000000000000001,7)
create table r(v decimal(65,30))
select id,a/b from t
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
insert into r select a/b from t where id=1
-- expect-diff: open audit finding
show warnings
select id,x*y from t
-- expect-diff: open audit finding
select sum(x*y) from t
select avg(x*y) from t
-- expect-diff: open audit finding
select sum(x*y)*1000000000 from t
-- expect-diff: open audit finding
select id,x*y*1000 from t
-- expect-diff: open audit finding
select id,x*y*x from t
select id,x*x*x*x from t
-- expect-diff: open audit finding
select id,x*y=round(x*y,30) from t
-- expect-diff: open audit finding
select id,x*y>round(x*y,30) from t
select id,x*y-round(x*y,30) from t
select id,cast(x*y as decimal(65,30)) from t
-- expect-diff: open audit finding
select count(distinct x*y) from t
-- expect-diff: open audit finding
select x*y,count(*) from t group by x*y
-- expect-diff: open audit finding
select a/b,count(*) from t group by a/b
-- expect-diff: open audit finding
select count(distinct a/b) from t
-- expect-diff: open audit finding
select count(*) from t t1 join t t2 on t1.a/t1.b=t2.a/t2.b
-- expect-diff: open audit finding
select a/3,count(*) from t group by a/3
select n*a from t
select a*100 from t where a=12345
select id,a*n*n*n*n*n*n*n*n*n from t
select id,n*n*n*n*n*n*n*n*n*n*a from t
select id,x%y,y%x,a%b,(a/b)%(b/3) from t
select id,x*n,x*n*n,x*0.01*n from t
select id,floor(x*y*1000000),ceil(x*y),round(x*y,31),truncate(x*y,29) from t
insert into r select x*y from t
-- expect-diff: open audit finding
select v from r
insert into r select sum(x*y) from t
-- expect-diff: open audit finding
select v from r
