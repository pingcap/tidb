#!/usr/bin/env python3
"""The packets of two running servers, case by case.

    compare-packets.py GO_PORT RUST_PORT [CASE...]
    compare-packets.py --record GO_PORT FILE

Speaks the MySQL protocol by hand over raw sockets: broken and odd handshakes,
authentication switches, COM_CHANGE_USER and COM_RESET_CONNECTION, then every
other command with and without CLIENT_DEPRECATE_EOF. Prints each packet that
differs (`-` first server, `+` second). Differences that stay: Go panics on a
command packet that is too short, and answers with the panic's text.

--record writes what the first server answers to the command cases, for
tests/pipeline_mysql_client_source.rs (`packets_match_go`). Creates and drops
users cp1 to cp7 and tables in `test`, and sets global variables, so run it on
servers that are yours. Never send COM_SHUTDOWN: it stops the server. Needs
pymysql.
"""
import hashlib, re, socket, struct, sys, pymysql
P41,CONN_DB,SSL,PROTO,PLUGIN,ATTRS,LENENC,DEPEOF,TXN,SECURE=0x200,8,0x800,0x200,0x80000,0x100000,0x200000,0x1000000,0x2000,0x8000
BASE=P41|SECURE|PLUGIN|TXN|1|0x20000
def native(pw,salt):
    if not pw: return b''
    a=hashlib.sha1(pw.encode()).digest(); b=hashlib.sha1(a).digest(); c=hashlib.sha1(salt+b).digest()
    return bytes(x^y for x,y in zip(a,c))
class C:
    def __init__(s,port):
        s.s=socket.create_connection(('127.0.0.1',port)); s.s.settimeout(5); s.out=[]; s.sent=[]; s.dead=False
        g=s.read(False)
        if g[0]==255: s.out.append(g); s.dead=True; return
        i=g.index(0,1)+1; s.salt=g[i+4:i+12]
        s.caps=struct.unpack('<H',g[i+13:i+15])[0]|struct.unpack('<H',g[i+18:i+20])[0]<<16
        s.salt+=g[i+31:i+43]; s.out.append(('greeting',hex(s.caps),g[i+15],g[i+16:i+18].hex(),g[i+44:]))
    def raw(s,n):
        b=b''
        while len(b)<n:
            x=s.s.recv(n-len(b))
            if not x: raise EOFError
            b+=x
        return b
    def read(s,log=True):
        try:
            h=s.raw(4); p=s.raw(h[0]|h[1]<<8|h[2]<<16)
        except EOFError: s.out.append('EOF'); raise
        except ConnectionResetError: s.out.append('EOF'); raise EOFError
        except socket.timeout: s.out.append('TIMEOUT'); raise EOFError
        s.seq=h[3]+1
        if log: s.out.append((h[3],p.replace(getattr(s,'salt',b'\xff'*20),b'<salt>')))
        return p
    def write(s,p,seq):
        s.sent.append((len(s.out),seq&255,p))
        s.s.sendall(struct.pack('<I',len(p))[:3]+bytes([seq&255])+p)
    def resp(s,user='root',auth=b'',db=None,plugin='mysql_native_password',caps=BASE,attrs=None,coll=46):
        if db is not None: caps|=CONN_DB
        if attrs is not None: caps|=ATTRS
        p=struct.pack('<IIB',caps,1<<24,coll)+b'\0'*23+user.encode()+b'\0'
        p+= bytes([len(auth)])+auth if caps&(SECURE|LENENC) else auth+b'\0'
        if db is not None: p+=db.encode()+b'\0'
        if caps&PLUGIN: p+=plugin.encode()+b'\0'
        if attrs is not None: p+=attrs
        return p
    def drain(s,n=40):
        try:
            for _ in range(n): s.read()
        except EOFError: pass
    def cmd(s,p):
        s.write(p,0); return s.read()
    def q(s,sql):
        """one text result, until the final EOF, OK or error"""
        s.write(b'\3'+sql.encode(),0); p=s.read()
        if p[0] in (0,255): return
        eofs=0
        while eofs<2:
            p=s.read()
            if p[0]==255: return
            if p[0]==254 and len(p)<9: eofs+=1
def run(f,port):
    c=None
    try:
        c=C(port)
        if not c.dead: f(c)
        else: c.drain()
    except EOFError: pass
    except OSError as e: c.out.append(repr(e))
    try: c.s.close()
    except Exception: pass
    return c.out
T={}
def t(f): T[f.__name__]=f; return f
@t
def login(c): c.write(c.resp(),1); c.read(); c.q("select user(),current_user(),database(),@@character_set_client,@@collation_connection")
@t
def one_byte(c): c.write(b'\x01',1); c.drain()
@t
def empty_packet(c): c.write(b'',1); c.drain()
@t
def pre_41(c): c.write(struct.pack('<HI',1,0)+b'root\0',1); c.drain()
@t
def two_bytes(c): c.write(struct.pack('<H',P41),1); c.drain()
@t
def header_only(c): c.write(c.resp()[:32],1); c.drain()
@t
def header_cut(c): c.write(c.resp()[:20],1); c.drain()
@t
def body_cut(c): c.write(c.resp(auth=b'x'*20)[:45],1); c.drain()
@t
def no_user_end(c): c.write(c.resp()[:34],1); c.drain()
@t
def wrong_sequence(c): c.write(c.resp(),5); c.drain()
@t
def ssl_not_offered(c): c.write(c.resp(caps=BASE|SSL),1); c.drain(1)
@t
def ssl_request_only(c): c.write(c.resp(caps=BASE|SSL)[:32],1); c.drain()
@t
def attrs_ok(c): c.write(c.resp(attrs=b'\x08\x03foo\x03bar'),1); c.drain(1); c.q("select attr_name,attr_value from performance_schema.session_connect_attrs where processlist_id=connection_id()")
@t
def attrs_cut(c): c.write(c.resp(attrs=b'\x20\x03foo\x03bar'),1); c.drain(1)
@t
def attrs_huge(c): c.write(c.resp(attrs=b'\xfd\x00\x00\x02'+(b'\x01k\xfc\xf0\xff'+b'v'*0xfff0)*3),1); c.drain(1)
@t
def bad_password(c): c.write(c.resp(auth=b'x'*20),1); c.drain()
@t
def no_such_user(c): c.write(c.resp(user='nobody9'),1); c.drain()
@t
def no_such_user_pw(c): c.write(c.resp(user='nobody9',auth=b'x'*20),1); c.drain()
@t
def no_such_db(c): c.write(c.resp(db='nodb9'),1); c.drain()
@t
def denied_db(c): c.write(c.resp(user='cp1',db='mysql'),1); c.drain()
@t
def with_db(c): c.write(c.resp(db='test'),1); c.read(); c.q('select database()')
@t
def bad_collation(c): c.write(c.resp(coll=253),1); c.drain()
@t
def zero_collation(c): c.write(c.resp(coll=0),1); c.drain(1); c.q('select @@collation_connection,@@character_set_client')
@t
def latin1(c): c.write(c.resp(coll=8),1); c.drain(1); c.q('select @@collation_connection,@@character_set_client')
@t
def unknown_plugin(c): c.write(c.resp(plugin='zz_plugin'),1); c.drain(2)
@t
def switch(c): c.write(c.resp(user='cp2',plugin='caching_sha2_password',auth=b'y'*32),1); c.read(); c.write(native('pw',c.salt),c.seq); c.drain(1)
@t
def switch_empty(c): c.write(c.resp(user='cp2',plugin='caching_sha2_password',auth=b'y'*32),1); c.read(); c.write(b'',c.seq); c.drain()
@t
def switch_eof(c): c.write(c.resp(user='cp2',plugin='caching_sha2_password',auth=b'y'*32),1); c.read(); c.s.shutdown(1); c.drain()
@t
def sha2(c): c.write(c.resp(user='cp3',plugin='caching_sha2_password',auth=b'y'*32),1); c.read(); c.write(b'pw\0',c.seq); c.drain(1)
@t
def sha2_wrong(c): c.write(c.resp(user='cp3',plugin='caching_sha2_password',auth=b'y'*32),1); c.read(); c.write(b'pwx\0',c.seq); c.drain()
@t
def sha2_from_native(c):
    c.write(c.resp(user='cp3',auth=b'y'*20),1); c.read(); c.write(b'z'*32,c.seq); c.read(); c.write(b'pw\0',c.seq); c.drain(1)
@t
def no_plugin_auth(c): c.write(c.resp(user='cp2',caps=BASE&~PLUGIN,auth=native('pw',c.salt)),1); c.drain(1)
@t
def no_plugin_auth_sha2(c): c.write(c.resp(user='cp3',caps=BASE&~PLUGIN,auth=b'y'*20),1); c.drain(1)
@t
def sm3(c): c.write(c.resp(user='cp4',plugin='tidb_sm3_password',auth=b'y'*32),1); c.read(); c.write(b'pw\0',c.seq); c.drain(1)
@t
def locked(c): c.write(c.resp(user='cp5'),1); c.drain()
@t
def socket_user(c): c.write(c.resp(user='cp6'),1); c.drain()
@t
def socket_plugin(c): c.write(c.resp(plugin='auth_socket'),1); c.drain(2)
@t
def deprecate_eof(c): c.write(c.resp(caps=BASE|DEPEOF),1); c.read(); c.write(b'\3select 1',0); [c.read() for _ in range(4)]
def cu(user,auth=b'',db='',coll=b'\x2e\0',plugin=b'mysql_native_password\0'): return b'\x11'+user.encode()+b'\0'+bytes([len(auth)])+auth+db.encode()+b'\0'+coll+plugin
def lg(c,**k): c.write(c.resp(**k),1); c.read()
WHO="select user(),current_user(),database(),@@collation_connection,@@autocommit"
@t
def change_user(c): lg(c); c.q("set @a=1,autocommit=0"); c.cmd(cu('cp2',native('pw',c.salt),'test')); c.q(WHO); c.q("select @a")
@t
def change_user_bad(c): lg(c,db='test'); c.q("set @a=1"); c.cmd(cu('cp2',b'x'*20)); c.q(WHO); c.q("select @a")
@t
def change_user_nodb(c): lg(c,db='test'); c.cmd(cu('root',db='nodb9')); c.q(WHO); c.cmd(b'\x1f'); c.q(WHO)
@t
def change_user_short(c):
    lg(c)
    for p in (b'\x11',b'\x11root',b'\x11root\0',b'\x11root\0\x14abc',b'\x11root\0\0',b'\x11root\0\0test',b'\x11root\0\0\0\x08'): c.cmd(p); c.q(WHO)
@t
def change_user_sha2(c): lg(c); c.cmd(cu('cp3',b'y'*32,plugin=b'caching_sha2_password\0')); c.write(b'pw\0',c.seq); c.read(); c.q(WHO)
@t
def change_user_switch(c): lg(c); c.cmd(cu('cp3',b'y'*20)); c.write(b'z'*32,c.seq); c.read(); c.write(b'pw\0',c.seq); c.read(); c.q(WHO)
@t
def change_user_unknown_plugin(c): lg(c); c.cmd(cu('root',plugin=b'zz_plugin\0')); c.q(WHO)
@t
def change_user_locked(c): lg(c); c.cmd(cu('cp5')); c.q(WHO); c.cmd(cu('nobody9')); c.q(WHO); c.cmd(cu('cp6')); c.q(WHO)
@t
def reset(c): lg(c,db='test'); c.q("set @a=1,autocommit=0,names latin1"); c.cmd(b'\x1f'); c.q(WHO); c.q("select @a"); c.q('use mysql'); c.cmd(b'\x1f'); c.q(WHO)
@t
def reset_init_db(c): lg(c); c.cmd(b'\2test'); c.cmd(b'\x1f'); c.q(WHO); c.cmd(b'\2nodb9'); c.q(WHO); c.cmd(b'\x1f'); c.q(WHO)
@t
def reset_dropped_db(c): lg(c,db='cpd'); c.q('drop database if exists cpd'); c.cmd(b'\x1f'); c.q(WHO); c.q('create database cpd')
@t
def in_txn(c): lg(c); c.q('begin'); c.cmd(b'\x0e'); c.cmd(b'\x1f'); c.cmd(b'\x0e')
@t
def commands(c):
    lg(c)
    for p in (b'\x0e',b'\x07\x01',b'\x07\x02',b'\x1b\0\0',b'\x1b\1\0',b'\x1b\x09\0',b'\x1b',b'\x0d',b'\x50',b'\x05',b'\x06',b'\x19',b'\x0a',b'\x0c\1\0\0\0',b'\x18\1',b'\x17\1',b'\x1a\1',b'\x1c\1',b'\x19\1'): c.cmd(p)
@t
def empty_command(c): lg(c); c.write(b'',0); c.drain()
@t
def quit(c): lg(c); c.write(b'\1',0); c.drain()
@t
def command_sequence(c): lg(c); c.write(b'\x0e',3); c.drain()
@t
def set_autocommit_status(c): lg(c); c.q('set autocommit=0'); c.cmd(b'\x0e')
def settle(c,wait=0.25):
    """every packet until the server is quiet"""
    c.s.settimeout(wait)
    try:
        while True: c.read()
    except EOFError:
        if c.out[-1]=='TIMEOUT': c.out.pop()
    c.s.settimeout(5)
def go(c,p): c.write(p,0); settle(c)
def prep(c,sql):
    c.write(b'\x16'+sql.encode(),0); n=len(c.out); settle(c); p=c.out[n]
    return p[1][1:5] if p!='EOF' and p[1][0]==0 else None
def ex(c,i,flag=0,tail=b''): go(c,b'\x17'+i+bytes([flag])+struct.pack('<I',1)+tail)
def fetch(c,i,n): go(c,b'\x1c'+i+struct.pack('<I',n))
RECORDED={}
def both(name):
    def deco(f):
        for cap,suffix in ((0,''),(DEPEOF,'_dep')):
            def g(c,cap=cap,f=f): lg(c,db='test',caps=BASE|cap); f(c)
            g.__name__=name+suffix; T[name+suffix]=g; RECORDED[name+suffix]=(BASE|CONN_DB|cap,f)
        return f
    return deco
TABLE="drop table if exists cpt; create table cpt(a int primary key,b int); replace into cpt values(1,1),(2,2),(3,3)"
WARN="select 1/0,cast('x' as signed)"
def pre(c,sql):
    for x in sql.split(';'): go(c,b'\3'+x.strip().encode())
@both('eof_after_rows')
def _(c):
    pre(c,TABLE); go(c,b'\3update cpt set b=b+1'); go(c,b'\x1b\0\0'); go(c,b'\3update cpt set b=b+1'); go(c,b'\4cpt\0')
    go(c,b'\3update cpt set b=b+1'); i=prep(c,'select a,b from cpt where a>?'); prep(c,'insert into cpt values(?,?)'); prep(c,'select 1'); go(c,b'\x0e'); go(c,b'\x1b\1\0')
@both('eof_after_warnings')
def _(c):
    go(c,b'\3'+WARN.encode()); go(c,b'\x1b\0\0'); go(c,b'\3'+WARN.encode()); go(c,b'\4cpt\0'); go(c,b'\3'+WARN.encode()); prep(c,'select a from cpt'); go(c,b'\3'+WARN.encode()); go(c,b'\x0e')
@both('cursor')
def _(c):
    pre(c,TABLE); i=prep(c,'select a from cpt order by a'); ex(c,i,1); fetch(c,i,2); fetch(c,i,5); fetch(c,i,5); go(c,b'\x1a'+i); fetch(c,i,1); ex(c,i,1); fetch(c,i,0); fetch(c,i,3); ex(c,i,0); fetch(c,b'\x63\0\0\0',1); go(c,b'\x0e')
@both('cursor_dml')
def _(c):
    pre(c,TABLE); i=prep(c,'update cpt set b=b+1'); ex(c,i,1); fetch(c,i,1); ex(c,i,2); ex(c,i,4); ex(c,i,0); go(c,b'\x1a\x63\0\0\0'); go(c,b'\x19\x63\0\0\0'); go(c,b'\x18\x63\0\0\0\0\0x'); go(c,b'\x18'+i+b'\5\0x'); go(c,b'\x17\x63\0\0\0\0\1\0\0\0'); go(c,b'\x0e')
@both('cursor_params')
def _(c):
    pre(c,TABLE); i=prep(c,'select a,? from cpt where a>=? order by a'); T1=b'\0\1\xfd\0\x08\0'
    ex(c,i,1,T1+b'\2ab'+struct.pack('<q',2)); fetch(c,i,1); fetch(c,i,1); fetch(c,i,1); ex(c,i,0,b'\0\0\2cd'+struct.pack('<q',1)); ex(c,i,0,b'\0'); go(c,b'\x18'+i+b'\0\0long'); ex(c,i,0,b'\0\0'+struct.pack('<q',3)); go(c,b'\x0e')
@both('init_db')
def _(c):
    go(c,b'\2mysql'); go(c,b'\2a`b'); go(c,b'\2nodb9'); go(c,b'\2'); go(c,b'\3select database()')
@both('multi')
def _(c):
    go(c,b'\3select 1;select 2'); go(c,b'\x1b\0\0'); pre(c,TABLE); go(c,b'\3select 1/0;update cpt set b=b+1;select 2;'); go(c,b'\3select 1;selec 2'); go(c,b'\3select 1;select * from nosuch;select 3'); go(c,b'\3'); go(c,b'\3;'); go(c,b'\3-- x'); go(c,b'\3select 1;;select 2'); go(c,b'\x1b\2\0'); go(c,b'\x1b\0'); go(c,b'\x0e')
@both('charset_results')
def _(c):
    go(c,b'\x1b\0\0'); go(c,"\3set names utf8mb4;set character_set_results=latin1;select '\u00e9';set character_set_results=utf8mb4;select '\u00e9'".encode()); go(c,"\3set character_set_results=gbk;select '\u4e2d'".encode()); go(c,"\3select '\u4e2d'".encode()); i=prep(c,"select a,'\u4e2d' from cpt"); go(c,b'\3set names utf8mb4'); ex(c,i)
@both('odd')
def _(c):
    go(c,b'\7\1'); go(c,b'\7\2'); go(c,b'\x55abc'); go(c,b'\x05x'); go(c,b'\3select 1\0'); go(c,b'\3select 1\0\0'); prep(c,'select 1\0'); go(c,b'\x04nosuch\0'); prep(c,'selec 1'); prep(c,'select * from nosuch'); prep(c,''); prep(c,'select 1;select 2'); go(c,b'\x0e')
@both('local_infile_refused')
def _(c):
    pre(c,TABLE); go(c,b"\3load data local infile '/x' into table cpt"); go(c,b'\3shutdow'); go(c,b'\x0e')
@both('txn_status')
def _(c):
    pre(c,TABLE); go(c,b'\3begin'); go(c,b'\3select a from cpt where a=1'); i=prep(c,'select a from cpt'); ex(c,i,1); fetch(c,i,9); go(c,b'\x1b\1\0'); go(c,b'\3commit'); go(c,b'\x0e')
@both('counts')
def _(c):
    pre(c,TABLE); up=b'\3update cpt set b=b+1'
    for x in ['selec 1','select * from nosuch','insert into cpt values(9,9)',"prepare s from 'select 1'"]: go(c,up); prep(c,x); go(c,b'\x0e')
    for x in ['update nosuch set a=1','insert into cpt values(1,1)','insert into cpt values(7,7),(1,1)','select * from nosuch','set @@nosuch=1','execute nosuch','explain select 1','begin','rollback','set @a=1','create table if not exists cpt(a int)','batch on nosuch limit 1 delete from cpt where a=1',"load data local infile '/x' into table nosuch",'selec 1']: go(c,up); go(c,b'\3'+x.encode()); go(c,b'\x0e')
@both('columns')
def _(c):
    for x in ["cast(1 as signed),cast('1' as unsigned),convert(1,signed),-cast(1 as signed),cast(null as signed),cast(1 as signed)+1,sum(cast(1 as signed)),ifnull(cast(1 as signed),2),concat(cast(1 as signed))",
      "cast(1 as year),cast(1 as decimal(5,2)),cast('1' as char(3)),cast('1' as binary),cast('1' as datetime(3)),cast('1' as double),cast('{}' as json)",
      "@@autocommit,@@sql_mode,@@foreign_key_checks,@@tidb_distsql_scan_concurrency,@@auto_increment_increment,@@global.autocommit,@@autocommit+1,ifnull(@@sql_mode,'x'),-@@autocommit",
      "date'2020-01-01',timestamp'2020-01-01 01:02:03',timestamp'2020-01-01 01:02:03.4',time'01:02:03',time'01:02:03.45'"]: go(c,b'\3select '+x.encode())
@both('fixed_schemas')
def _(c):
    pre(c,TABLE)
    for x in ["explain select 1","explain format='brief' select 1","explain format='verbose' select 1","explain format='plan_tree' select 1","explain format='tidb_json' select 1","explain format='hint' select 1","explain format='dot' select 1","explain create table x(a int)","desc cpt",
      "trace format='bad' select 1",
      "show tables like 'cpt'","show full tables like 'cpt'","show databases like 'test'","show columns from cpt","show full columns from cpt","show columns from cpt where Field='b'","show index from cpt","show create table cpt","show create database test","show table status like 'nosuch'","show open tables","show warnings","show errors","show count(*) warnings","show charset","show charset where Charset='binary'","show collation where Charset='binary'","show engines","show engines where Engine='nosuch'","show privileges","show triggers","show events","show procedure status","show plugins","show profiles","show profile","show bindings","show binding_cache status where 1=0","show stats_meta where db_name='nosuch'","show stats_topn where db_name='nosuch'","show stats_locked","show placement labels","show import jobs","show import groups","show variables like 'autocommit'","show variables where 1=0","show table cpt next_row_id","show affinity","show masking policies for cpt",
      "admin show ddl job queries 999999","admin show ddl job queries limit 1 offset 999999","admin show slow recent 0","admin show bdr role","admin cancel ddl jobs 999999","admin checksum table nosuch","admin check index cpt primary (1,2)","admin show cpt next_row_id",
      "split table cpt between (0) and (1000) regions 1","recommend index show option","batch on a limit 1 dry run delete from cpt where a=1","batch on a limit 1 dry run query delete from cpt where a=1","batch on a limit 1 delete from cpt where a=1"]: go(c,b'\3'+x.encode())
    for x in ["explain select 1","show columns from cpt","show session_states","admin show bdr role","admin show ddl","trace select 1","trace plan select 1","trace plan target='estimation' select 1","trace plan target='bad' select 1","select a from cpt"]: prep(c,x)
def local_infile_ok(c):
    pre(c,TABLE); go(c,b'\3delete from cpt'); go(c,b"\3load data local infile '/x' into table cpt"); c.write(b'1\t2\n3\tq\n',c.seq); c.write(b'',c.seq+1); settle(c); go(c,b'\x0e'); go(c,b"\3load data local infile '/x' into table nosuch"); go(c,b'\x0e')
@t
def local_infile(c): lg(c,db='test',caps=BASE|128); local_infile_ok(c)
RECORDED['local_infile_ok']=(BASE|CONN_DB|128,local_infile_ok)

def admin(port,*sqls):
    k=pymysql.connect(host='127.0.0.1',port=port,user='root'); u=k.cursor()
    for s in sqls: u.execute(s)
    k.close()
SETUP=["create user cp1","create user cp2 identified by 'pw'","create user cp3 identified with 'caching_sha2_password' by 'pw'","create user cp4 identified with 'tidb_sm3_password' by 'pw'","create user cp5 account lock","create user cp6 identified with 'auth_socket'","create user cp7 with max_user_connections 1","create database if not exists cpd","grant all on test.* to cp2,cp3"]
def main(a,b,names):
    r={}
    for p in (a,b):
        admin(p,*["drop user if exists cp%d"%i for i in range(1,8)],*SETUP)
        o=r[p]={}
        for n,f in T.items():
            if names and n not in names: continue
            o[n]=run(f,p)
        if names: continue
        for v in ("set autocommit=0","begin","set names latin1","select 1/0","set @x=1; select * from nodb9.t","create table test.cpi(a int)"):
            admin(p,"set global init_connect='%s'"%v)
            def f(c): c.write(c.resp(user='cp1'),1); c.read(); c.q(WHO); c.cmd(b'\x0e')
            o['init_connect '+v]=run(f,p)
        admin(p,"set global init_connect=''","drop user if exists cp1","create user cp1","set global require_secure_transport=0")
        k=C(p); lg(k,user='cp7')
        o['second of one']=run(lambda c:(c.write(c.resp(user='cp7'),1),c.drain()),p); k.s.close()
        admin(p,"set global max_connections=1"); k=C(p); lg(k)
        o['over max_connections']=run(lambda c:(c.write(c.resp(),1),c.drain()),p); k.out.clear(); k.q("set global max_connections=0"); k.s.close()
    norm=lambda x: re.sub(r"connection \d+|processlist \d+",'connection N',repr(x))
    same=0
    for n in r[a]:
        x,y=r[a][n],r[b][n]
        if norm(x)==norm(y): same+=1; continue
        print('##',n)
        for i in range(max(len(x),len(y))):
            u=x[i] if i<len(x) else None; v=y[i] if i<len(y) else None
            if norm(u)!=norm(v): print('  - ',repr(u)[:300]); print('  + ',repr(v)[:300])
    print(same,'same of',len(r[a]))
def record(port,path):
    """`case NAME CAPABILITIES`, then `> SEQUENCE PACKET` of the client and `< SEQUENCE PACKET` of the server"""
    admin(port,"drop table if exists test.cpt","drop table if exists test.nosuch","set global tidb_redact_log='OFF'")
    with open(path,'w') as o:
        o.write('# Packets of Go TiDB, recorded by difftests/compare-packets.py --record.\n')
        for name,(caps,f) in RECORDED.items():
            c=C(port); lg(c,db='test',caps=caps&~CONN_DB); c.sent.clear(); c.out.clear(); f(c); c.s.close()
            o.write(f'case {name} {caps}\n')
            sent=c.sent+[(len(c.out),0,None)]
            for (at,seq,p),(end,_,_) in zip(sent,sent[1:]):
                o.write(f'> {seq} {p.hex()}\n')
                for q in c.out[at:end]: o.write(f'< {q[0]} {q[1].hex()}\n')
    admin(port,"set global tidb_redact_log=default")
if __name__=='__main__':
    if sys.argv[1]=='--record': record(int(sys.argv[2]),sys.argv[3])
    else: main(int(sys.argv[1]),int(sys.argv[2]),sys.argv[3:])
