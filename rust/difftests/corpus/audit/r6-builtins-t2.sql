create table v(id int primary key, a varbinary(20), b varbinary(80), l varchar(20) charset latin1, u varchar(20))
insert into v values(1,x'fffe4142',null,x'e941e9','éaé'),(2,x'20ff2041',null,x'20e9','  é'),(3,'abc',null,'abc','abc')
update v set b=left(trim(a),2)
select id,hex(b) from v
update v set b=left(concat(a,x'ff'),2)
select id,hex(b) from v
update v set b=right(concat_ws(x'fe',a,x'ff'),2)
select id,hex(b) from v
update v set b=reverse(replace(a,'A','B'))
select id,hex(b) from v
update v set b=reverse(trim(a))
select id,hex(b) from v
update v set b=reverse(make_set(1,a))
select id,hex(b) from v
update v set b=left(substring_index(a,'A',1),1)
select id,hex(b) from v
update v set b=left(repeat(a,2),6)
select id,hex(b) from v
update v set b=left(ltrim(a),1)
select id,hex(b) from v
update v set b=insert(concat(a,'x'),1,1,'z')
select id,hex(b) from v
update v set b=lpad(concat(a),6,'z')
select id,hex(b) from v
update v set b=quote(concat(a))
select id,hex(b) from v
update v set b=left(elt(1,a,'x'),1)
select id,hex(b) from v
update v set b=left(export_set(1,a,'x','',1),1)
select id,hex(b) from v
update v set b=left(from_base64(to_base64(a)),1)
select id,hex(b) from v
update v set b=left(ifnull(a,'x'),1)
select id,hex(b) from v
update v set b=left(if(id>0,a,'x'),1)
select id,hex(b) from v
update v set b=left(case when id>0 then a else 'x' end,1)
select id,hex(b) from v
update v set b=left(coalesce(a,'x'),1)
select id,hex(b) from v
update v set b=left(greatest(a,''),1)
select id,hex(b) from v
update v set b=left(cast(a as binary(5)),1)
select id,hex(b) from v
update v set b=left(any_value(a),1)
select id,hex(b) from v
update v set b=left(l,1)
select id,hex(b) from v
update v set b=insert(l,50,1,'x')
-- expect-diff: open audit finding
select id,hex(b) from v
update v set b=upper(l)
select id,hex(b) from v
update v set b=reverse(l)
select id,hex(b) from v
update v set b=lpad(l,8,'x')
select id,hex(b) from v
update v set b=lpad(l,8,l)
select id,hex(b) from v
update v set b=rpad(l,2,l)
select id,hex(b) from v
update v set b=quote(l)
select id,hex(b) from v
update v set b=translate(l,'A','B')
select id,hex(b) from v
update v set b=substr(l,2)
select id,hex(b) from v
update v set b=replace(l,'A','B')
select id,hex(b) from v
update v set b=locate('A',l)
select id,hex(b) from v
update v set b=instr(l,'A')
select id,hex(b) from v
update v set b=ord(l)
select id,hex(b) from v
update v set b=char_length(l)
select id,hex(b) from v
update v set b=soundex(l)
select id,hex(b) from v
update v set b=find_in_set('abc',l)
select id,hex(b) from v
update v set b=convert(l using utf8mb4)
select id,hex(b) from v
update v set b=convert(l using gbk)
select id,hex(b) from v
update v set b=convert(l using ascii)
select id,hex(b) from v
