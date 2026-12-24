create table t(id int primary key, s varchar(20) collate utf8mb4_0900_ai_ci, b varchar(20))
insert into t(id,s) values (1,convert(x'f0afa0ff' using utf8mb4))
insert into t(id,b) values (3,convert(x'c387' using utf8mb4))
select convert(b using gbk) from t
select convert('Ç' using gbk)
select hex(convert(b using gbk)) from t where id=3
select convert(b using latin1) from t where id=3
select convert('中' using ascii)
select convert(cast(b as char charset gbk) using utf8mb4) from t
show warnings
insert into t(id,b) values (4,convert('Ç' using gbk))
select cast(b as char charset gbk) from t
show warnings
