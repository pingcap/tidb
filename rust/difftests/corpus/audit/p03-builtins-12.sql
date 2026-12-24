select concat(1/3), length(1/3)
create table z(id int primary key,a decimal(10,2),b decimal(10,3),s varchar(60))
insert into z values(1,1.5,3,'')
update z set s=a/b
select s,concat(a/b) from z
