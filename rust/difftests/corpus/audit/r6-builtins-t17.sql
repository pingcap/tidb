create table g(id int primary key, b varbinary(20), d date, r varbinary(100))
insert into g values(1,x'ff00fe','2024-01-02',null),(2,x'e4bd','2024-01-02',null)
select id,hex(greatest(b,d)),hex(greatest(d,b)),hex(least(d,b)) from g
update g set r=greatest(b,d)
select id,hex(r) from g
select hex(greatest(x'ff00fe',date '2024-01-02')),hex(greatest(date '2024-01-02',x'ff00fe',timestamp '2024-01-02 00:00:00'))
insert into g values(3,null,null,greatest(date '2024-01-02',x'ff00fe'))
select id,hex(r) from g
select id from g where greatest(b,d)=x'ff00fe'
delete from g where greatest(b,d)=x'ff00fe'
select id from g
