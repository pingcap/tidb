create table e1(id int primary key, j json, s varchar(20), v varbinary(20), dt datetime, da date, bi bigint, tm time)
insert into e1 values(1,'"x"','abc','abc','2024-01-31 10:00:00','2024-01-31',5,'10:00:00'),(2,'"abc"','x','x','2024-01-31 10:00:00','2024-01-31',5,'10:00:00')
explain format='brief' select j between s and j,j not between j and s,s between j and s from e1
explain format='brief' select j>=s and j<=j,j<=j,j=j from e1
@select j>=s and j<=j,j<=j,j=j,j>=s,j between s and j from e1
explain format='brief' select date_add(dt,interval x'35' day),date_add('2024-01-01',interval x'35' day) from e1
explain format='brief' select date_add(dt,interval b'101' day),timestampadd(day,x'35',dt) from e1
@select date_add(dt,interval b'101' second),dt+interval x'35' minute_second from e1
@select date_add(dt,interval cast(x'35' as binary) day),date_add(dt,interval concat(x'35') day),date_add(dt,interval '5' day) from e1
select * from e1 where dt > date_sub('2024-02-01',interval x'35' day)
