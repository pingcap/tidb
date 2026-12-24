create table z(id int primary key auto_increment,v varbinary(16),s varchar(80))
insert into z(v) values(x'ff020304')
set @v=x'ff020304',@m=x'00000000000000000000ffff01020304',@k='a'
select inet6_ntoa(@v),is_ipv4_mapped(@m),hex(@v),hex(concat(@v,'a'))
prepare p from 'select inet6_ntoa(?),is_ipv4_mapped(?),hex(?),md5(?),length(?),hex(aes_encrypt(?,?)),? in (x\'ff020304\'),hex(concat(?)),timestamp(?)'
-- expect-diff: open audit finding
execute p using @v,@m,@v,@v,@v,@v,@k,@v,@v,@v
-- expect-diff: open audit finding
execute p using @v,@m,@v,@v,@v,@v,@k,@v,@v,@v
insert into z(s) values(inet6_ntoa(x'ff020304'))
insert into z(id) select id+10 from z where inet6_ntoa(v)=inet6_ntoa(x'ff020304')
delete from z where inet6_ntoa(v)=inet6_ntoa(x'ff020304')
select id,s from z order by id
select ifnull(null,1.5),ifnull(1,1.50),if(null,1,2.5),if('a',1,2),nullif(1,1.0),nullif('a','A'),nullif('a','A' collate utf8mb4_general_ci),case 1 when 1.0 then 'x' else 2 end,case when null then 1 end,coalesce(null,null),if(1,date'2024-01-01',1),ifnull(date'2024-01-01',time'1:0:0'),case when 0 then 1 else time'1:0:0' end
select greatest(1,'2'),greatest('a','B'),least('10',9),greatest(1,null),least(date'2024-01-01','2023-01-01'),greatest(date'2024-01-01',20250101),least(time'1:0:0','0:0:1'),greatest(1.5,2),greatest('a',1),least(1e0,0.5)
select interval(null,1),interval(3,1,2,3,4),interval(1.5,1,2),interval('2',1,2,3),interval(-1,0),interval(1,null,2),interval(5,null,1,10),interval(18446744073709551615,-1,1)
select 1<=>null,null<=>null,isnull(1/0),1 is true,null is not true,'a' is false,strcmp('a','A'),strcmp('a',null),strcmp('a','A' collate utf8mb4_general_ci),!1,not null,1 xor null,1 and null,0 and null,1 or null,0||null
select 5&'3',5|null,~0,~-1,1<<64,1<<-1,18446744073709551615>>63,-1>>1,5^1.5,'a'|1,-(-9223372036854775808),-18446744073709551615,-'1x',-null,+'a'
select - -9223372036854775808
select -cast(9223372036854775808 as unsigned)
select -cast(9223372036854775809 as unsigned)
select 9223372036854775807+1
select cast(1 as unsigned)-2
select -1 div cast(1 as unsigned)
select 7 div 0,7 mod 0,-7 mod 3,7 mod -3,-7.5 mod 2,7.5 div 2,5/0,0/5,1/3,1e308*10
select -9223372036854775808 div -1
select cast(-9223372036854775808 as signed) % -1,mod(5,null),5.5%0.3,18446744073709551615 % -2,-5 % 18446744073709551615
set sql_mode='NO_UNSIGNED_SUBTRACTION'
select cast(1 as unsigned)-2,cast(0 as unsigned)-cast(1 as unsigned),18446744073709551615-1,cast(-1 as signed)-18446744073709551615
select 0-9223372036854775809
set sql_mode='PIPES_AS_CONCAT,ANSI_QUOTES,HIGH_NOT_PRECEDENCE,NO_BACKSLASH_ESCAPES,REAL_AS_FLOAT,IGNORE_SPACE'
-- expect-diff: open audit finding
select 'a'||'b'||null,'a'||1,not 1 between 0 and 2,'a\nb','%\_%' like '%\_%','a%' like 'a\%',1||0
set sql_mode='PAD_CHAR_TO_FULL_LENGTH'
-- expect-diff: open audit finding
create table c(a char(5),b binary(5));insert into c values('ab','ab')
insert into c values('ab','ab')
select concat(a,'|'),length(a),concat(b,'|'),a='ab',char_length(a),hex(a),md5(a),a like 'ab',json_quote(a),cast(a as char(3)) from c
set sql_mode=default
select concat(a,'|'),length(a),hex(b),b='ab',length(b),b like 'ab%',a like 'ab' from c
@select aes_encrypt('a','k','iv'),hex(aes_encrypt('a',null)),aes_decrypt('xx','k'),aes_decrypt(null,'k'),hex(aes_encrypt('','k')),aes_decrypt(aes_encrypt('é','k'),'k')
set block_encryption_mode='aes-256-cbc'
select aes_encrypt('a','k')
select aes_encrypt('a','k','short')
@select hex(aes_encrypt('a','k','0123456789abcdefgh')),aes_decrypt(aes_encrypt('a','k','0123456789abcdef'),'k','0123456789abcdef'),aes_encrypt('a','k',null),aes_encrypt(null,'k','x'),aes_decrypt('zz','k','0123456789abcdef')
set block_encryption_mode='aes-128-ofb'
select hex(aes_encrypt('abc','k','0123456789abcdef')),hex(aes_encrypt(repeat('a',33),'k','0123456789abcdef'))
set block_encryption_mode='aes-192-cfb128'
select hex(aes_encrypt('abc','k','0123456789abcdef'))
set block_encryption_mode='aes-192-cfb'
set block_encryption_mode='aes-192-ecb'
@select hex(aes_encrypt('abc',repeat('k',40))),hex(aes_encrypt('abc','k','iv'))
@select uncompress('x'),uncompress(''),uncompressed_length('x'),uncompressed_length(''),uncompressed_length('abcdefgh'),length(compress('')),hex(compress('a')),uncompress(compress(repeat('a',1000)))=repeat('a',1000),compress(null),uncompress(x'0100000000')
@select sha2('a',224),sha2('a',0),sha2('a',1),sha2('a',null),sha2('a','512'),sha2(null,256),md5(''),sha(null),password(''),password(null),encode('a','b')=encode('a','b'),decode(encode('abc','k'),'k'),sm3('abc'),validate_password_strength(''),validate_password_strength('abcdefgh'),validate_password_strength(null)
