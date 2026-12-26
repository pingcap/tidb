create table b3(a tinyint unsigned not null primary key, b int not null)
explain delete from b3 where (a=18446744073709551615)
explain delete from b3 where a=18446744073709551615
explain delete from b3 where (a)=18446744073709551615
explain delete from b3 where a=(18446744073709551615)
