create table p1(id bigint, a varchar(20) collate utf8mb4_general_ci, b varchar(20) collate utf8mb4_unicode_ci, c char(8) collate utf8mb4_0900_ai_ci, d varbinary(10), e text collate utf8mb4_unicode_ci, f decimal(20,5), g enum('b','a','C') collate utf8mb4_general_ci, h set('x','Y') , i datetime(3), j float, k year, l bit(12), primary key(a(3),id) clustered, key ka(a), key kb(b,a), unique key kc(c(2),id), key kd(d(2)), key ke(e(4)), key kf(f,g), key kg(g,h), key ki(i,j), key kl(l,k), unique key ku(b(3),f))
insert into p1 values(1,'ABC  ','straße','é ',x'00FF10','Ünïcode text',1.10,'b','x,Y','2020-01-01 00:00:00.1234',1.5,2020,5)
insert into p1 values(2,'abcd','STRASSE ','E','ab ','unicode  ',-1.1,'C','','2020-01-01',-0.0,1999,b'111111111111')
insert into p1 values(3,'ab','','  ','','',0,null,null,null,null,null,null)
insert into p1 values(4,'中文字符','😀','😀',x'ffffffff','中文字符很长',99999.99999,'a','y','9999-12-31 23:59:59.999',1e30,0,0)
insert into p1 values(5,'ABC','x','x','x','x',1.1,'A','X','2020-01-01 00:00:00.123',1.5,2020,5)
insert into p1 values(1,'abc','q','q','q','q',1.1,'A','X','2020-01-01 00:00:00.123',1.5,2020,5)
insert into p1 values(6,'zz','STRaße','z','q','q',1.1,'A','X','2020-01-01 00:00:00.123',1.5,2020,5)
insert into p1 values(7,'zz','STRAx','z','q','q',1.1,'A','X','2020-01-01 00:00:00.123',1.5,2020,5)
admin check table p1
select * from p1 use index(primary) order by id
select id,a from p1 use index(ka) where a>'' order by a,id
select id,b,a from p1 use index(kb) where b>='' order by b,a,id
select id,c from p1 use index(kc) order by id
select id,c from p1 use index(kc) where c='é'
select id,d from p1 use index(kd) where d like 'a%'
select id,e from p1 use index(ke) where e='UNICODE'
select id,e from p1 use index(ke) where e like 'uni%'
select id,f,g from p1 use index(kf) where f>=0 order by f,id
select id,g,h from p1 use index(kg) where g is not null order by g,id
select id,g from p1 use index(kg) where g='A'
select id,i,j from p1 use index(ki) where i>='2020-01-01' order by i,j,id
select id,l+0,k from p1 use index(kl) where l>0 order by l,k,id
select id,b,f from p1 use index(ku) where b='strasse' order by id
update p1 set a=upper(a), b=concat(b,' '), c=lower(c), e=upper(e) where id<5
admin check table p1
select id,a,b,c,e from p1 order by id
delete from p1 where a='AB'
admin check table p1
alter table p1 add index kz(a,b,c,d,f,g,h,i,j,k,l), add unique index kz2(e(3),id)
admin check table p1
select id,a,b,c,d,f,g,h,i,j,k,l+0 from p1 use index(kz) where a>'' order by id
create table p2(a varchar(20) collate utf8mb4_unicode_ci, b decimal(10,2), c int, primary key(a,b) clustered, unique key u(c), key kc(c,b))
insert into p2 values('A ',1.50,1),('b',-1.5,2),('ß',0,3),('é',99999999.99,null),('E',2,null)
insert into p2 values('a',1.5,9)
insert into p2 values('ss',0,9)
insert into p2 values('B',-1.50,8) on duplicate key update c=20
insert into p2 values('zz',1,2),('yy',1,20) on duplicate key update a=concat(a,'x'),b=b+1
replace into p2 values('SS',0,1)
select *,hex(a) from p2 use index(primary) order by a,b
select a,b,c from p2 use index(u) where c>0 order by c
select a,b,c from p2 use index(kc) where c is null order by b
admin check table p2
create table p3(a varchar(10) collate utf8mb4_bin, b char(5) collate utf8mb4_bin, c int, primary key(a,b) nonclustered, key(b,a), key(a(2)))
insert into p3 values('x ','y ',1),('x','y2',2),('','',3)
insert into p3 values('x','y',1)
select a,length(a),b,length(b),c from p3 order by c
select a,length(a),b from p3 use index(b) where b>='' order by b,a
admin check table p3
create table p4(t time(2), y year, d date, ts timestamp(1) default '2020-01-01 00:00:01', v varchar(5), primary key(t,y,d,ts) clustered, key(v), unique key(v,d))
insert into p4 values('-10:11:12.345',2000,'2020-01-01','2020-02-02 10:10:10.15','a'),('838:59:59',1901,'0001-01-01','1970-01-02 00:00:01','b'),('00:00:00',0,'9999-12-31','2038-01-19 03:14:07','A')
-- expect-diff: open audit finding
select * from p4 use index(v) where v>'' order by v
select * from p4 where t<0
select * from p4 where t=-101112.35
-- expect-diff: open audit finding
select * from p4 where t between '-11:00:00' and '01:00:00' order by t
admin check table p4
