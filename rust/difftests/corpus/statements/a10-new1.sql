create table t(a int)
import into t from '/tmp/x.csv' with nosuch
show warnings
import into t from '/tmp/x.csv' with disk_quota='0x10'
show warnings
import into t from '/tmp/x.csv' format 'xx'
show warnings
import into t from 's3://b/a' with cloud_storage_uri='s3://b/%zz'
import into t from 's3://b/a' with cloud_storage_uri='s3://b/a?sse-kms-context=zz'
import into t from 's3://b/a' with cloud_storage_uri='s3:///a'
import into t from 's3://b/a' with cloud_storage_uri='S3://b/a?access-key=x', __force_merge_step, __force_merge_step
import into t from 'hdfs://b/x.csv'
show warnings
import into t from 'zzz://b/x.csv'
import into t from 's3:///x.csv'
import into t from 'gs://b/'
