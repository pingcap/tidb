select hex(left(concat(x'fffe41','a'),2)), hex(reverse(concat(x'fffe41')))
select hex(right(unhex('fffe41'),2)), hex(reverse(unhex('fffe41'))), hex(reverse(trim(x'20fffe20')))
select hex(insert(concat(x'fffe41'),1,1,'z')), hex(lpad(concat(x'fffe41'),5,'z')), hex(rpad(concat(x'fffe41'),2,'z'))
select hex(left(concat(unhex('fffe41')),2)), hex(quote(concat(x'ff')))
prepare s from 'select hex(left(concat(?,?),2)), hex(reverse(concat(?,x\'ff\')))'
set @a=x'fffe', @b='a'
execute s using @a,@b,@a
create table w(a varbinary(20), g varbinary(20) as (left(concat(a,'x'),2)) stored, k varbinary(20))
insert into w(a,k) values(x'fffe41', reverse(concat(x'fffe','q')))
select hex(a),hex(g),hex(k) from w
insert into w(a,k) select a, reverse(concat(a,'q')) from w
select hex(a),hex(g),hex(k) from w
select hex(left(concat(a,'x'),2)) from w
select /*+ inl_join(w2) */ hex(left(concat(w1.a,w2.k),2)) from w w1, w w2 where left(concat(w1.a,w2.k),2)=x'fffe'
select sha1(left(concat(aes_encrypt('a','b'),'x'),20))
delete from w where left(concat(a,'x'),2)=x'fffe'
select count(*) from w
create table w2(a varbinary(20), b int, unique key((left(concat(a,'x'),2))))
insert into w2 values(x'fffe',1)
insert into w2 values(x'fefd',1)
select count(*) from w2 where left(concat(a,'x'),2)=x'fefd'
admin check table w2
select md5(left(concat(x'ff',a),2)) from w2 order by 1
