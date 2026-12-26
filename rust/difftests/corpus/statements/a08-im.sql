create table im1(a int primary key,b int);
create table im2(a int primary key,b int);
explain format='brief' import into im2 from (select * from im1);
explain format='brief' import into im2 from (select a,sum(b) from im1 group by a) with thread=2, disk_quota='1gib';
drop table im1,im2;
