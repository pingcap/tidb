create table a1(id int primary key, x int, y varchar(10), z decimal(5,2), e enum('a','b','c'), n int not null, d datetime)
create table a2(id int primary key, x int, y varchar(10), z decimal(5,2), e enum('a','b','c'), n int not null, d datetime)
insert into a1 values (1,1,'a',1.5,'a',1,'2020-01-01'),(2,2,'b',2.5,'b',2,'2020-01-02'),(3,null,null,null,null,3,null),(4,4,'d',4,'c',4,'2020-01-04')
insert into a2 values (1,1,'a',1.5,'a',1,'2020-01-01'),(2,2,'b',2.5,'b',2,'2020-01-02'),(3,null,null,null,null,3,null),(5,5,'E',5,'c',5,'2020-01-05')
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x and a1.x=1
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x where a1.x=1
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x and a1.x is null
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x and ifnull(a1.x,1)=1
select a1.id,a2.id from a1 left join a2 on a1.x<=>a2.x and a1.x=1
select a1.id,a2.id from a1 left join a2 on a1.x=null
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x where a1.x=null
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x where a1.x=1 and a1.x=2
select a1.id,a2.id from a1 left join a2 on a1.x=1 and a1.x=2
select a1.id,a2.id from a1 left join a2 on a1.x=a2.x where a2.x=1 or a1.x=4
select a1.id,a2.id from a1 left join a2 on a1.e=a2.e and a1.e='a'
select a1.id,a2.id from a1 left join a2 on a1.e=a2.e and a1.e=1
select a1.id,a2.id from a1 left join a2 on a1.e='a' and a2.e='a'
select a1.id,a2.id from a1 left join a2 on a1.e=a2.e where a1.e=2
select a1.id,a2.id from a1 left join a2 on a1.e=a2.e where a1.e='zz'
select a1.id,a2.id from a1 join a2 on a1.e=a2.e where a1.e in ('a','c')
select a1.id,a2.id from a1 join a2 on a1.x=a2.x and a2.n=a1.n and a1.n>1
select a1.id,(a1.x in (select x from a2)) from a1
select a1.id,(a1.x in (select x from a2 where a2.n=a1.n)) from a1
select a1.id,(a1.n in (select n from a2 where a2.n>1)) from a1
select a1.id,(a1.x not in (select x from a2)) from a1
select a1.id from a1 where a1.x not in (select x from a2 where x is not null) and a1.x>2
select a1.id from a1 where a1.n not in (select n from a2) and a1.n>2
select a1.id from a1 where a1.x not in (select x from a2) and a1.x=4
select a1.id,(1 in (select x from a2 where a2.x=a1.x)) from a1
select a1.id,(7 in (select x from a2)) from a1
select a1.id from a1 where not exists (select 1 from a2 where a2.x=a1.x and a1.x=1)
select a1.id from a1 where exists (select 1 from a2 where a2.x=a1.x and a1.x=1)
select a1.id from a1 where x=1 and x='1x'
select a1.id from a1 where x=1 and x=1.5
select a1.id from a1 where x=1 and (x=2 or n=1)
select a1.id from a1 where (x=1 and n=x) or (x=2 and n<>x)
select a1.id from a1 where x=n and n=z
select a1.id from a1 where x=n and x in (n,5)
select a1.id from a1 where x=n and n in (x,5) and x<>2
select a1.id from a1 where x=n and (x=n or y='q')
select a1.id from a1 where x=n and not(x=n)
select a1.id from a1 where x=n and (x<=>n)
select a1.id from a1 where x=n and n is null
select a1.id from a1 where y=y and y='a'
select a1.id from a1 where x=x
select a1.id from a1 where x=1 and x=n and n=2
select a1.id from a1 where '0'
select a1.id from a1 where '0.4'
select a1.id from a1 where 0.0
select a1.id from a1 where ''
select a1.id from a1 where x=1 and '0'
select a1.id from a1 where x=1 and null
select a1.id from a1 left join a2 on '0' where a1.id<3
select a1.id from a1 where z=1.5 and z=1.50
select a1.id from a1 where z='1.5' and z=1.5
select a1.id from a1 where d='2020-01-01' and d='2020-1-1'
select a1.id from a1 where d='2020-01-01' and d=20200101
select a1.id from a1 where x=true and x=1
select a1.id from a1 where x=1 and x is true
select a1.id from a1 where x=2 and x is true
select a1.id from a1 where x=1 and x like '1'
select a1.id from a1 where z=1.5 and z like '1.50'
select a1.id from a1 where z=1.5 and json_array(z)=json_array(1.50)
select a1.id from a1 where x=1 and json_type(cast(x as json))='INTEGER'
select a1.id from a1 where d='2020-01-01' and json_type(cast(d as json))='DATETIME'
select a1.id from a1 where y='a' and collation(y)='utf8mb4_bin'
select a1.id from a1 where x=1 group by x having x=1
select a1.id from a1 where e='a' and e=1
select a1.id from a1 where e='a' and e+0=1
select a1.id from a1 where e='a' and concat(e)='a'
select a1.id from a1 where e='A'
