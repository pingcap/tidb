create table m(id int primary key, bi bigint, dd decimal(65,30), d20 decimal(20,0), a decimal(65,0), b decimal(40,30))
insert into m values(1,9223372036854775807,99999999999999999999999999999999999.999999999999999999999999999999,9223372036854775807,12345678901234567890123456789012345678901234567890123456789012345,1.234567890123456789012345678901),(2,123456789012345678,12345678901234567890123456789012345.123456789012345678901234567891,18446744073709551615,99999999999999999999999999999999999999999999999999999999999999999,9999999999.999999999999999999999999999999),(3,-1,0.000000000000000000000000000001,1,1,0.000000000000000000000000000001)
@select bi*dd from m
@select dd*bi from m
@select d20*dd from m
@select a*b from m
@select b*a from m
@select dd*b from m
@select b*b from m
@select cast(bi*dd as char) from m
@select a*d20 from m
@select a/b,a div b,a%b from m
@select dd/bi,bi/dd,dd%bi,dd div bi from m
@select a+b,a-b,b-a,dd+dd from m
@select sum(a),avg(a),sum(dd),sum(b),avg(b) from m
@select round(dd,29),round(dd,-30),truncate(a,-60),ceil(dd),floor(dd),round(a,30) from m
@select -a,abs(dd),sign(b),pow(b,2),sqrt(b) from m
@select cast(a as signed),cast(a as unsigned),cast(b as char(5)),cast(a as double),cast(dd as decimal(10,2)) from m
@select id from m where bi*dd > 922337203599999999999999999999999999999999999999999999.9999
create table m2(x decimal(65,20))
-- expect-diff: open audit finding
insert into m2 select bi*dd from m
-- expect-diff: open audit finding
insert into m2 select a*b from m where id=1
select * from m2
insert ignore into m2 select a*b from m
show warnings
select * from m2
