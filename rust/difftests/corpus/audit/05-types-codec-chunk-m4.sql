create table t(id int primary key,p decimal(18,9),q decimal(18,9),m decimal(20,6),n bigint,r decimal(20,16))
insert into t values(1,123456.123456789,98765.987654321,12345678901234.123456,1000000000,1234.1234567890123456),(2,1.1,2.2,3.3,4,5.5)
select id,p*p*p from t
select id,p*p*p*p from t
select id,p*p*q*q from t
select id,p*p*p*p/7 from t
select id,sum(p*p*p*p) from t group by id
select id,m*m*m from t
select id,m*m*n from t
select id,m*n*n from t
select id,m*n*n*n from t
select id,n*n*n*n*m from t
select id,m*(m+1)*(m-1) from t
select id,r*r from t
-- expect-diff: open audit finding
select id,r*r*1000 from t
select id,sum(r*r) from t group by id
select id,r*r+0.1,r*r-1,-(r*r) from t
select sum(r*r),avg(r*r) from t
select id,(r*r)/3 from t
select id,(r*r)%3 from t
-- expect-diff: open audit finding
select id,r*r*n from t
-- expect-diff: open audit finding
select id,cast(r*r*n as char) from t
create table s(v decimal(65,10))
insert into s select r*r*n from t
insert into s select p*p*p*p from t
insert into s select m*m*n from t
select * from s
select round(m*n*n*n,2) from t
select id,m/n,n/m,m*1.5/n from t
select id,1000000000000*n*n*m from t
