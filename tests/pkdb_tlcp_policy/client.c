/*
 * Copyright 2026 PingCAP, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/* Public Connector/C API consumer for disposable loopback fixtures. */
#include <tidb_client.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
  MYSQL *mysql;
  MYSQL_RES *result;
  MYSQL_ROW row;
  tidb_security_options options = {0};
  tidb_security_info info = {0};
  unsigned int timeout = 3, code = 0;
  enum mysql_protocol_type tcp = MYSQL_PROTOCOL_TCP;
  my_bool yes = 1, no = 0;
  int connected = 0, ok = 0, encrypted = 0;
  const char *password = getenv("TLCP_TEST_PASSWORD");
  char state[6] = "HY000";
  if (argc != 12 || mysql_library_init(0, NULL, NULL)) return 2;
  if (!password) password = "";
  mysql = mysql_init(NULL);
  if (!mysql) return 2;
  mysql_options(mysql, MYSQL_OPT_PROTOCOL, &tcp);
  mysql_options(mysql, MYSQL_OPT_CONNECT_TIMEOUT, &timeout);
  mysql_options(mysql, MYSQL_OPT_READ_TIMEOUT, &timeout);
  mysql_options(mysql, MYSQL_OPT_WRITE_TIMEOUT, &timeout);
  mysql_options(mysql, MYSQL_PLUGIN_DIR, argv[11]);
  if (!strcmp(argv[9], "tlcp")) {
    options.struct_size = sizeof(options);
    options.version = TIDB_SECURITY_VERSION;
    options.mode = TIDB_SECURITY_TLCP_REQUIRED;
    options.ca_file = argv[2];
    options.server_name = "localhost";
    options.cipher_list = argv[3];
    if (strcmp(argv[4], "-")) {
      options.sign_certificate = argv[4];
      options.sign_key = argv[5];
      options.enc_certificate = argv[6];
      options.enc_key = argv[7];
    }
    if (tidb_set_security_options(mysql, &options)) goto done;
  } else if (!strcmp(argv[9], "tls")) {
    mysql_options(mysql, MYSQL_OPT_SSL_CA, argv[2]);
    mysql_options(mysql, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, &yes);
    mysql_options(mysql, MYSQL_OPT_SSL_ENFORCE, &yes);
  } else {
    mysql_options(mysql, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, &no);
    mysql_options(mysql, MYSQL_OPT_SSL_ENFORCE, &no);
  }
  connected = mysql_real_connect(mysql, "127.0.0.1", argv[8], password,
                                 NULL, (unsigned int)atoi(argv[1]), NULL, 0) != NULL;
  if (!connected) goto done;
  encrypted = mysql_get_ssl_cipher(mysql) != NULL;
  info.struct_size = sizeof(info);
  info.version = TIDB_SECURITY_VERSION;
  if (!strcmp(argv[9], "tlcp") && tidb_get_security_info(mysql, &info)) goto done;
  if (strcmp(argv[10], "-")) {
    char statement[4096];
    FILE *input = fopen(argv[10], "r");
    if (!input) goto done;
    ok = 1;
    while (fgets(statement, sizeof(statement), input)) {
      if (mysql_query(mysql, statement)) { ok = 0; break; }
    }
    fclose(input);
  } else {
    if (mysql_query(mysql, "SELECT 1") || !(result = mysql_store_result(mysql))) goto done;
    row = mysql_fetch_row(result);
    ok = row && row[0] && !strcmp(row[0], "1");
    mysql_free_result(result);
    if (!ok || mysql_reset_connection(mysql) ||
        mysql_change_user(mysql, argv[8], password, NULL) ||
        mysql_query(mysql, "SELECT 1") || !(result = mysql_store_result(mysql))) {
      ok = 0;
      goto done;
    }
    mysql_free_result(result);
  }
done:
  code = mysql_errno(mysql);
  memcpy(state, mysql_sqlstate(mysql), 5);
  mysql_close(mysql);
  mysql_library_end();
  printf("{\"connected\":%d,\"ok\":%d,\"encrypted\":%d,\"errno\":%u,\"state\":\"%s\","
         "\"protocol_id\":%u,\"protocol\":\"%s\",\"cipher\":\"%s\",\"verified\":%u}\n",
         connected, ok, encrypted, code, state, info.protocol_id, info.protocol, info.cipher, info.verified);
  return 0;
}
