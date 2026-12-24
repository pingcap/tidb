select inet6_ntoa(inet6_aton('::ffff:1.2.3.4')),inet6_ntoa(x'00000000000000000000ffff01020304'),inet6_ntoa(x'00000000000000000000ffffffffffff'),inet6_ntoa(x'0000000000000000000000ff01020304')
create table n(id int primary key,v varbinary(16),t varchar(60))
insert into n values(1,inet6_aton('::ffff:1.2.3.4'),null),(2,inet6_aton('::ffff:c0a8:1'),null)
select inet6_ntoa(v) from n
update n set t=inet6_ntoa(v)
select t from n
