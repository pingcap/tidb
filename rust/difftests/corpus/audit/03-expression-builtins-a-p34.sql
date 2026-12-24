set @c='abc',@i=1
prepare a1 from 'select length(compress(?))'
execute a1 using @c
prepare a2 from 'select hex(compress(?))'
execute a2 using @c
prepare a3 from 'select compress(?)'
execute a3 using @c
prepare a4 from 'select length(compress(?)),1+?'
execute a4 using @c,@i
prepare a5 from 'select length(compress(?)),length(compress(?))'
execute a5 using @c,@c
prepare a6 from 'select uncompress(compress(?))'
execute a6 using @c
prepare a7 from 'select uncompress(compress(?)),length(compress(?))'
execute a7 using @c,@c
create table z(id int primary key auto_increment,b blob)
insert into z(id) values(1)
prepare a8 from 'update z set b=compress(?)'
-- expect-diff: open audit finding
execute a8 using @c
prepare a9 from 'update z set b=compress(?) where id=?'
-- expect-diff: open audit finding
execute a9 using @c,@i
prepare b1 from 'select id from z where compress(?)=b'
execute b1 using @c
prepare b2 from 'insert into z(b) select compress(?)'
execute b2 using @c
prepare b3 from 'insert into z(b) values(uncompress(compress(?)))'
execute b3 using @c
prepare b4 from 'select concat(compress(?),?)=1'
execute b4 using @c,@c
prepare b5 from 'select aes_encrypt(?,?),hex(aes_encrypt(?,?)),hex(random_bytes(?)) is null,hex(uuid_to_bin(uuid())) is null,hex(weight_string(?)),hex(unhex(?)),to_base64(?),hex(char(?)),hex(cast(? as binary))'
execute b5 using @c,@c,@c,@c,@i,@c,@c,@c,@i,@c
-- expect-diff: open audit finding
select id,length(b) from z order by id
