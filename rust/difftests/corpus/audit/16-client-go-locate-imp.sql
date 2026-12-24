create table t(a int primary key, b varchar(20))
import into t from '/nonexist/x.csv' with fields_terminated_by=0x22
import into t from '/nonexist/x.csv' with fields_enclosed_by=0x22
import into t from '/nonexist/x.csv' with fields_enclosed_by=b'100010'
import into t from '/nonexist/x.csv' with fields_enclosed_by='"'
