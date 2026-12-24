create table z(id int primary key, s varchar(30), f varchar(30))
insert into z values(1,'Jan 5 2024','%b %d %Y'),(2,'12','%h'),(3,'12','%T'),(4,'12','%r'),(5,'Feb','%b'),(6,'2024 100','%Y %j'),(7,'12:30 AM','%h:%i %p'),(8,'jan 5 2024','%b %d %Y'),(9,'January 5 2024','%M %d %Y'),(10,'May 5 2024','%b %d %Y'),(11,'12:5','%T'),(12,'12:30','%h:%i'),(13,'12:30:10','%I:%i:%s'),(14,'5 Jan 2024','%d %b %Y'),(15,'2024Jan5','%Y%b%d'),(16,'Sept 5 2024','%b %d %Y'),(17,'10:1','%r'),(18,'10:11:12','%T'),(19,'12:11:12 PM','%r')
@select id,str_to_date(s,f) from z
@select str_to_date('Jan 5 2024','%b %d %Y')
@select str_to_date('5 Jan 2024','%d %b %Y')
@select str_to_date('12:30','%h:%i')
@select str_to_date('January 5 2024','%M %d %Y')
@select str_to_date('12','%T'),str_to_date('10:1','%T'),str_to_date('10:11','%r')
@select convert_tz('2024-01-01','utc','Asia/Shanghai')
@select convert_tz('2024-01-01','UTC','asia/shanghai')
@select convert_tz('2024-01-01','Utc','Asia/shanghai')
@select convert_tz('9999-12-31 23:59:59','UTC','+08:00')
set time_zone='asia/shanghai'
select @@time_zone
@select regexp_instr(s,'a') from z where id=1
@select regexp_instr('','a'),regexp_instr('','^$')
create table r(s varchar(10))
insert into r values('')
@select regexp_instr(s,'a') from r
@select regexp_substr(s,'a') from r
@select regexp_replace(s,'a','b') from r
@select regexp_like(s,'a') from r
@select regexp_instr(s,'^$') from r
@select * from r where regexp_instr(s,'a')>0
