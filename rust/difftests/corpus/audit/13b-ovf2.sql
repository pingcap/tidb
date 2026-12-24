create table o1 (a varchar(40))
insert into o1 values ('9223372036854775807 1:00:00'),('9000000000000 1:00:00'),('9000000000000000:00:00')
select subtime('10:00:00', a) from o1
select 3
select addtime('10:00:00', '9000000000000 1:00:00')
select 4
select sha1(timediff('9223372036854775807 1:00:00','1:00:00'))
select 5
