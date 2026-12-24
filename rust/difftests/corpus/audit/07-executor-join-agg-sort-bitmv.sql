set @@session.tidb_mview_enable=1
create table b(id int primary key,g int,x bit(10),y bit(64),z bit(1),index i(g,x),index j(g,y),index k(g,z))
create materialized view log on b (id,g,x,y,z)
insert into b values(1,1,b'10',b'111',b'1'),(2,1,b'1000000000',x'ffffffffffffffff',b'0'),(3,2,null,null,null)
create materialized view mb (g,n,mx,mi,my,iy,mz,iz) refresh fast as select g,count(*),max(x),min(x),max(y),min(y),max(z),min(z) from b group by g
select g,n,hex(mx),hex(mi),hex(my),hex(iy),hex(mz),hex(iz) from mb
insert into b values(4,1,b'1111111111',b'0',b'1'),(5,2,b'11',x'8000000000000000',b'1'),(6,3,b'101',b'1',b'0')
refresh materialized view mb fast
select g,n,hex(mx),hex(mi),hex(my),hex(iy),hex(mz),hex(iz) from mb
delete from b where id in (2,4)
update b set x=b'1' where id=5
refresh materialized view mb fast
select g,n,hex(mx),hex(mi),hex(my),hex(iy),hex(mz),hex(iz) from mb
select g,count(*),hex(max(x)),hex(min(x)),hex(max(y)),hex(min(y)),hex(max(z)),hex(min(z)) from b group by g
refresh materialized view mb complete delta apply
select g,n,hex(mx),hex(mi),hex(my),hex(iy),hex(mz),hex(iz) from mb
