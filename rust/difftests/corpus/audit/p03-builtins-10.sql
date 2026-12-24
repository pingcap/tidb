create table q(id int primary key,t6 time(6),tm time,s varchar(40))
insert into q values(1,'838:59:59','838:59:59','')
update q set s=addtime(t6,tm)
select s from q
select subtime('0000-00-00',-1)
