create table m(id int primary key, bi bigint, dd decimal(65,30), a decimal(65,0), b decimal(40,30), p decimal(38,20), q decimal(38,20), r decimal(38,18), k decimal(5,2))
insert into m values(1,9223372036854775807,99999999999999999999999999999999999.999999999999999999999999999999,12345678901234567890123456789012345678901234567890123456789012345,1.234567890123456789012345678901,123456789012345678.12345678901234567891,987654321098765432.98765432109876543219,12345678901234567890.123456789012345678,1)
@select a+b from m
@select a-b from m
@select dd+dd from m
@select round(a,30) from m
@select round(dd,29) from m
@select a+0.5 from m
@select 12345678901234567890123456789012345678901234567890123456789012345+1.234567890123456789
@select 12345678901234567890123456789012345678901234567890123456789012345*1.234567890123456789
@select p*q from m
@select p*q*r from m
@select p*r*k from m
@select k*k*k*k*k*k*k*k from m
@select r*r*0.000000000000000001 from m
@select sum(p*q),sum(r*p) from m
insert into m(id,k) values(5,99999)
insert into m(id,k) values(5,'99999')
insert into m(id,k) values(5,1e10)
-- expect-diff: open audit finding
insert into m(id,k) select 5,99999
-- expect-diff: open audit finding
insert into m(id,k) select 5,bi from m
-- expect-diff: open audit finding
insert into m(id,k) select 5,a from m
update m set k=a
update m set k=dd
update m set k=bi*bi
update m set k=99999
