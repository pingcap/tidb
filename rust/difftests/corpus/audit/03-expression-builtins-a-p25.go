-- gorun 2d5f0e4a879e
OK
OK
OK
RS:255.2.3.4|1|FF020304|FF02030461
OK
RS:255.2.3.4|1|FF020304|f91df4a6aaadea179a16f0daa730ebaf|4|79C24EB1A780CD6BC12CA5FE4951E465|1|FF020304|<nil>
RS:255.2.3.4|1|FF020304|f91df4a6aaadea179a16f0daa730ebaf|4|79C24EB1A780CD6BC12CA5FE4951E465|1|FF020304|<nil>
OK
OK
OK
RS:11|<nil>;2|255.2.3.4
RS:1.5|1.00|2.5|2|<nil>|a|<nil>|x|<nil>|<nil>|2024-01-01|2024-01-01 00:00:00|01:00:00
RS:2|a|10|<nil>|2023-01-01|2025-01-01|01:00:00|2.0|a|0.5
RS:-1|3|1|2|0|1|2|2
RS:0|1|1|1|1|1|1|<nil>|0|0|<nil>|<nil>|<nil>|0|1|<nil>
RS:1|<nil>|18446744073709551615|0|0|0|1|9223372036854775807|7|1|9223372036854775808|-18446744073709551615|-1|<nil>|a
RS:9223372036854775808
RS:-9223372036854775808
RS:-9223372036854775809
ERR: 1690 BIGINT value is out of range in '(9223372036854775807 + 1)'
ERR: 1690 BIGINT UNSIGNED value is out of range in '(1 - 2)'
ERR: 1690 BIGINT UNSIGNED value is out of range in '(-1, 1)'
ERR: 1690 DOUBLE value is out of range in '(1e+308 * 10)'
ERR: 1690 BIGINT value is out of range in '(-9223372036854775808, -1)'
RS:0|<nil>|0.1|1|-5
OK
ERR: 1690 BIGINT value is out of range in '(18446744073709551615 - 1)'
ERR: 1690 BIGINT value is out of range in '(0 - 9223372036854775809)'
OK
RS:<nil>|a1|1|a\nb|1|0|10
OK
ERR: 1105 Execute() API doesn't support multiple statements any more
ERR: 1146 Table 'test.c' doesn't exist
ERR: 1146 Table 'test.c' doesn't exist
OK
ERR: 1146 Table 'test.c' doesn't exist
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select aes_encrypt('a','k','iv'),hex(aes_encrypt('a',null)),aes_decrypt('xx','k'),aes_decrypt(null,'k'),hex(aes_encrypt('','k')),aes_decrypt(aes_encrypt('é','k'),'k')"
OK
ERR: 1582 Incorrect parameter count in the call to native function 'aes_encrypt'
ERR: 1210 The initialization vector supplied to aes_encrypt is too short. Must be at least 16 bytes long
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(aes_encrypt('a','k','0123456789abcdefgh')),aes_decrypt(aes_encrypt('a','k','0123456789abcdef'),'k','0123456789abcdef'),aes_encrypt('a','k',null),aes_encrypt(null,'k','x'),aes_decrypt('zz','k','0123456789abcdef')"
OK
RS:C4B4B2|C4B7B0BDB111E0F630DF50D51E657DA8F8FC7417C28CDF692802C719C112C4FDA9
ERR: 1231 Variable 'block_encryption_mode' can't be set to the value of 'aes-192-cfb128'
RS:C4B4B2
OK
OK
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select hex(aes_encrypt('abc',repeat('k',40))),hex(aes_encrypt('abc','k','iv'))"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select uncompress('x'),uncompress(''),uncompressed_length('x'),uncompressed_length(''),uncompressed_length('abcdefgh'),length(compress('')),hex(compress('a')),uncompress(compress(repeat('a',1000)))=repeat('a',1000),compress(null),uncompress(x'0100000000')"
ERR: 1064 You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use line 1 column 7 near "@select sha2('a',224),sha2('a',0),sha2('a',1),sha2('a',null),sha2('a','512'),sha2(null,256),md5(''),sha(null),password(''),password(null),encode('a','b')=encode('a','b'),decode(encode('abc','k'),'k'),sm3('abc'),validate_password_strength(''),validate_password_strength('abcdefgh'),validate_password_strength(null)"
