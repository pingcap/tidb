create table t(id int primary key, i bigint, u bigint unsigned, bt bit(10), f float, db double, d decimal(20,4), s varchar(30) collate utf8mb4_general_ci, sb varchar(30), en enum('a','B','3'), st set('a','B','3'), dt datetime(3), ts timestamp(3), da date, tm time(3), y year, j json, vb varbinary(10))
insert into t values(1,1,18446744073709551615,5,0.1,-0.0,1.50,'A ','a ','a','a,B','2024-01-31 10:00:00.5','2024-01-31 10:00:00.5','2024-01-31','10:00:00.5',2024,'{"a":1}',x'ff00'),(2,-1,1,1023,2.5,1.5,1.5,'é','E','B','B','2024-01-31','2024-01-31','2024-01-31','10:00:00',2024,'1','a'),(3,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null,null)
select @a:=1
select @a:=null
select @a
select @a:=id,@a+1 from t order by id
select @a:=dt,@a from t order by id
select @a
select @a:=ts,@a from t order by id
select @a:=tm,@a+1 from t order by id
select @a:=j,@a from t order by id
select @a:=en,@a,@a+0 from t order by id
select @a:=bt,@a,@a+0,hex(@a) from t order by id
select @a:=vb,hex(@a),length(@a) from t order by id
select @a:=f,@a,@a+0 from t order by id
select @a:=d,@a,@a/3 from t order by id
select @a:=y,@a from t order by id
-- expect-diff: open audit finding
select @a:=u,@a,@a+0e0 from t order by id
select @a:=1.50,@a:=@a+1,@a
set @b=x'41'
select @b,@b+0,hex(@b),@b:=x'42',@b+0
set @c=b'101'
select @c,@c+0,@c=5
set @d=cast('2024-01-31' as date)
select @d,@d+0,@d+interval 1 day,@d='2024-01-31'
set @e=cast('10:00:00.5' as time)
select @e,@e+0
set @f=1e10,@g=1.10,@h='x ',@i=true,@k=cast('{"a":1}' as json),@l=18446744073709551615
select @f,@g,@h='x',@i,@k,json_extract(@k,'$.a'),@l,@l+0,@l-1,collation(@h),charset(@k),collation(@g)
@select id from t where i in (1,18446744073709551615) order by id
@select id from t where u in (-1,1) order by id
@select id from t where bt in (-1,5,'1023') order by id
@select id from t where bt not in (-1,-2) order by id
@select id from t where bt in (5.0,x'03ff') order by id
@select id from t where f in (0.1,2.5) order by id
@select id from t where f in (0.1) or db in (0) order by id
@select id from t where db in (0,null) order by id
@select id,db in (0),db in (-0.0),db in (1.5,null),db in (null,null),d in (1.500000,2),d in ('1.5'),d in (1.5e0) from t order by id
@select id,s in ('a'),s in ('a ','b'),sb in ('a'),s in ('E'),sb in ('e'),s in (sb),s in ('e' collate utf8mb4_bin),en in ('b'),en in (2),en in ('B',3),st in (3),st in ('B,a'),st in ('a,B') from t order by id
@select id,dt in ('2024-01-31'),dt in ('2024-01-31 10:00:00.500'),dt in (20240131),dt in ('x'),da in ('2024-01-31 10:00:00'),da in (dt),tm in ('10:00:00.5'),tm in (100000),tm in ('x',100000.5),ts in (dt),y in (24),y in ('24'),y in (2024.0) from t order by id
@select id,j in ('1'),j in (1),j in (cast('1' as json)),j in ('{"a": 1}'),j in (cast('{"a":1}' as json),2) from t order by id
@select id,vb in ('a'),vb in (x'ff00'),vb in (x'FF00',null),i in (id,1.0),i in (1,'1x'),id in (1,'2',3.0),id in (id+0,null) from t order by id
@select 1 in (null,1),1 in (null,2),null in (1),1 in (1.0,'1'),'1' in (1,'a'),(1,2) in ((1,2),(3,4)),(1,null) in ((1,2)),(1,null) in ((2,2)),1 in ('1x'),'a' in (0),date'2024-01-31' in ('2024-1-31'),time'10:00:00' in ('10:0:0')
create table w(k int primary key,i int,bt bit(10),f float,en enum('a','b'),st set('a','b'),dt datetime(3),tm time(3),y year,j json,vb varbinary(10),u bigint unsigned,d decimal(10,3),s char(5),b3 bit(3))
insert into w values(1,1,1,0.5,'a','a','2024-01-01','1:0:0',2020,'1','a',1,1.5,'a',1)
insert into w values(1,2,513,0.1,'b','a,b','2024-01-02 1:1:1.123','2:0:0.123',2021,'{"b":1}',x'ff00',18446744073709551615,2.5,'b  ',7) on duplicate key update i=values(i),bt=values(bt),f=values(f),en=values(en),st=values(st),dt=values(dt),tm=values(tm),y=values(y),j=values(j),vb=values(vb),u=values(u),d=values(d),s=values(s),b3=values(b3)
select k,i,hex(bt),f,en,st,dt,tm,y,j,hex(vb),u,d,s,hex(b3) from w
-- expect-diff: open audit finding
insert into w(k,i,bt,f,en,st) values(1,2,513,0.1,'b','a,b') on duplicate key update s=values(f),vb=values(bt),d=values(f)+values(bt),i=values(en)+0,u=values(st)+values(b3),j=json_array(values(f),values(en),values(i))
select k,i,hex(vb),d,s,u,j from w
insert into w(k) values(1) on duplicate key update s=concat(values(en),'x'),i=ifnull(values(i),7)
select s,i from w
select values(i),values(s) from w
select * from w where values(i)=1
prepare p from 'select id,? in (1,2),i in (?,?),s in (?,?),dt in (?),bt in (?,5),en in (?) from t order by id'
set @p1=1,@p2=-1,@p3=null,@p4='a',@p5='2024-01-31',@p6=-1,@p7='b'
execute p using @p1,@p2,@p3,@p4,@p3,@p5,@p6,@p7
set @p1='1x',@p2='1',@p3=1.0,@p4=0,@p5=20240131,@p6=5,@p7=2
execute p using @p1,@p2,@p3,@p4,@p3,@p5,@p6,@p7
