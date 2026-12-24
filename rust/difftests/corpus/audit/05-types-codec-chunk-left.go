-- gorun 2d5f0e4a879e
OK
OK
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.d.y' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.d.y' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:1|1
ERR: 1055 Expression #2 of SELECT list is not in GROUP BY clause and contains nonaggregated column 'test.d.y' which is not functionally dependent on columns in GROUP BY clause; this is incompatible with sql_mode=only_full_group_by
RS:2
RS:1|2
RS:<nil>
RS:Warning|1292|Incorrect datetime value: '99999999999999999999';Warning|1441|Datetime function: datetime field overflow
RS:<nil>
RS:Warning|1441|Datetime function: time field overflow
RS:<nil>
RS:2020-01-30 23:59:00
RS:<nil>
RS:Warning|1292|Incorrect time value: '24'
RS:<nil>
RS:Warning|1292|Incorrect time value: '{0 0 0 0 0 0 0}'
RS:<nil>
RS:Warning|1292|datetime%!(EXTRA types.PlainStr=20201010+0800)
RS:2020-10-10 12:34:56
RS:Warning|1292|Truncated incorrect datetime value: '20201010.1234567'
RS:<nil>
RS:Warning|1292|Incorrect datetime value: '2020-2-30'
RS:<nil>
RS:Warning|1292|Incorrect datetime value: '0000-00-00 00:00:00.000000'
RS:<nil>
RS:Warning|1690|Duration value is out of range in '99999999999'
RS:<nil>
RS:Warning|1690|Duration value is out of range in '8390000'
RS:2020-10-10 10:11:12.5
RS:2020-10-10 00:00:00.00
RS:10000-01-01 07:59:59.999999
ERR: 1105 strconv.Atoi: parsing "12z": invalid syntax
ERR: 1105 strconv.Atoi: parsing "10a": invalid syntax
RS:18446744073709551615
RS:Warning|1292|Truncated incorrect INTEGER value: '-1.5e-3';Warning|8031|Cast to unsigned converted negative integer to it's positive complement
RS:0
RS:Warning|1292|Truncated incorrect INTEGER value: '--5';Warning|8031|Cast to unsigned converted negative integer to it's positive complement
RS:0
RS:Warning|1292|Truncated incorrect DECIMAL value: '-5'
OK
ERR: 1690 constant 1e+300 overflows float
ERR: 1264 Out of range value for column 'f' at row 1
OK
RS:<nil>|0|<nil>|<nil>
OK
OK
RS:<nil>|0|<nil>|<nil>;<nil>|<nil>|<nil>|0000-00-00 00:00:00;<nil>|<nil>|<nil>|<nil>
OK
OK
RS:0
ERR: 1105 unsupport column type for pre-alloc 225
ERR: 1105 cannot cast from int to vector
ERR: 1105 cannot cast from bigint to vector
ERR: 1105 Hex invalid args, need int or string but get *types.FieldType
RS:Error|1105|Hex invalid args, need int or string but get *types.FieldType
