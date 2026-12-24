create table t(id int primary key, s varchar(20) collate utf8mb4_0900_ai_ci, key(s))
insert into t values (1,convert(x'f0afa080' using utf8mb4))
insert into t values (2,convert(x'f0ada080' using utf8mb4))
insert into t values (3,convert(x'f0aca4a0' using utf8mb4))
select id,hex(s),hex(weight_string(s)) from t
select id from t where s>'a'
create table u(id int primary key, s varchar(20) collate utf8mb4_0900_ai_ci)
insert into u values (1,convert(x'f0aca080' using utf8mb4)),(2,'a')
insert into u values (3,convert(x'f0aea080' using utf8mb4)),(4,'b')
insert into u values (5,convert(x'f0acba80' using utf8mb4)),(6,'c')
select id from u order by s
select id from u where s='a'
select count(*) from u group by s
select id from u where s like 'a%'
