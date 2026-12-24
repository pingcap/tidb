-- gorun 2d5f0e4a879e
OK
ERR: 1105 cannot convert datum from unsigned bigint to type year
OK
ERR: 1105 cannot convert datum from unsigned bigint to type year
ERR: 1105 cannot convert datum from double to type year
OK
OK
OK
OK
OK
OK
RS:Warning|1264|Out of range value for column 'y' at row 18;Warning|1264|Out of range value for column 'y' at row 3;Warning|1264|Out of range value for column 'y' at row 4;Warning|1264|Out of range value for column 'y' at row 7;Warning|1264|Out of range value for column 'y' at row 8;Warning|1366|Incorrect year value: '12abc' for column 'y' at row 10;Warning|1366|Incorrect year value: '2020-10-10' for column 'y' at row 15;Warning|1366|Incorrect year value: 'abc' for column 'y' at row 9
RS:10|1901;11|2155;12|2155;13|0;14|0;15|2012;16|2021;17|2021;18|2020;19|<nil>;1|0;20|2020;21|2020;22|2026;23|1901;24|2001;25|2020;26|2020;27|2003;2|2000;3|2000;4|0;5|1970;6|1970;7|1970;8|1901;9|1901
OK
OK
OK
OK
OK
ERR: 1366 Incorrect year value: '12abc' for column 'y' at row 1
ERR: 1264 Out of range value for column 'y' at row 1
OK
OK
ERR: 1105 cannot convert datum from unsigned bigint to type year
RS:10|1901;11|2155;12|2155;13|0;14|0;15|2012;16|2021;17|2021;18|2020;19|<nil>;1|0;20|2020;21|2020;22|2026;23|1901;24|2001;25|2020;26|2020;27|2003;28|0;29|1970;2|2000;30|2021;31|2021;32|2020;33|2026;3|2000;4|0;5|1970;6|1970;7|1970;8|1901;9|1901
RS:0|70|70|2020|2021|-1|3000|20201010|0|<nil>|2026
RS:Warning|1292|Truncated incorrect INTEGER value: '2020-10-10';Warning|1292|Truncated incorrect INTEGER value: 'abc'
