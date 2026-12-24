select hex(weight_string(convert(x'f0acbaa1' using utf8mb4) collate utf8mb4_0900_ai_ci))
select hex(weight_string(convert(x'f0acbaa0' using utf8mb4) collate utf8mb4_0900_ai_ci))
select hex(weight_string(convert(x'f0acbaa2' using utf8mb4) collate utf8mb4_0900_ai_ci))
create table u(id int primary key, s varchar(20) collate utf8mb4_0900_ai_ci, key(s))
insert into u values (1,convert(x'f0acbaa1' using utf8mb4))
insert into u values (2,'a')
select id from u order by s
select id from u ignore index(s) where s='a'
select count(*) from u group by s
select convert(x'f0acbaa1' using utf8mb4) collate utf8mb4_0900_ai_ci = 'a'
