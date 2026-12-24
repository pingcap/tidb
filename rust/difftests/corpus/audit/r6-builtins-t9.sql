select 'foo-x@a.com' regexp '^[\\w-.]+@[\\w-]+\\.com$'
select 'foo-x@a.com' regexp '^[\\w-\\.]+@'
select 'a' regexp '^[\\d-\\s]+$'
select '1 - 2' regexp '^[\\d-\\s]+$'
create table a9(id int, s varchar(20))
insert into a9 values(1,'<b>x</b>'),(2,'b x'),(3,'b')
select id from a9 where s regexp '\\<b'
select id from a9 where s regexp '\\<b\\>'
select id,regexp_replace(s,'\\<b\\>','#') from a9
delete from a9 where s regexp '\\<b'
select * from a9
select 'alpha' regexp '^[[:alpha]]$','a]' regexp '^[[:alpha]]$','x' regexp '[[:alpha]'
select 'a' regexp '[\\s-a]','é' regexp '[\\W-a]'
