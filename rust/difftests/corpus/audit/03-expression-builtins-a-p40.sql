create table z(id int primary key,d0 datetime,d1 datetime(1),d3 datetime(3),d6 datetime(6),t3 timestamp(3),r double,dc decimal(20,6),s varchar(40))
insert into z values(1,'2024-01-31 10:11:12','2024-01-31 10:11:12.3','2024-01-31 10:11:12.345','2024-01-31 10:11:12.345678','2024-01-31 10:11:12.345',0,0,'')
select unix_timestamp(d1)+0e0 from z
select unix_timestamp(d3)+0e0 from z
select unix_timestamp(d6)+0e0 from z
select unix_timestamp(t3)+0e0 from z
select sum(unix_timestamp(d3)) from z
select avg(unix_timestamp(d6)) from z
select max(unix_timestamp(d3)),min(unix_timestamp(d3)) from z
select unix_timestamp(d3)+0 from z
select unix_timestamp(d3)+1.5 from z
select unix_timestamp(d3)/2 from z
select concat(unix_timestamp(d3)) from z
select floor(unix_timestamp(d3)) from z
select round(unix_timestamp(d3)) from z
select round(unix_timestamp(d3),1) from z
select cast(unix_timestamp(d3) as signed) from z
select cast(unix_timestamp(d3) as char) from z
select cast(unix_timestamp(d3) as decimal(20,1)) from z
select unix_timestamp(d3)*1000 from z
select unix_timestamp(d3)='1706667072.345' from z
select id from z where unix_timestamp(d3)='1706667072.345'
select id from z where unix_timestamp(d3)=1706667072.345
select id from z where unix_timestamp(d3)>1706667072
select from_unixtime(unix_timestamp(d3)) from z
select unix_timestamp(d3) div 60 from z
select unix_timestamp(d3) % 60 from z
select id from z order by unix_timestamp(d3)
select unix_timestamp(d3),count(*) from z group by unix_timestamp(d3)
select unix_timestamp(d3)-unix_timestamp(d1),unix_timestamp(d6)-unix_timestamp(d3) from z
select ifnull(unix_timestamp(d3),0),if(1,unix_timestamp(d3),0),coalesce(unix_timestamp(d3),0e0) from z
select greatest(unix_timestamp(d3),1e0) from z
select json_array(unix_timestamp(d3)) from z
update z set r=unix_timestamp(d3)+0e0
select r from z
update z set dc=unix_timestamp(d6),s=unix_timestamp(d6)
select dc,s from z
delete from z where unix_timestamp(d3)>1e0
select count(*) from z
