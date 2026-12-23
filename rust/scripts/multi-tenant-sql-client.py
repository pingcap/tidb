#!/usr/bin/env python3
"""Live regression suite for two tenant accounts on one development TiDB listener.

Run directly with PyMySQL installed. Set TIDB_MULTI_KEYSPACE_DEV_ROOT_PASSWORD
to the test password for both accounts. TIDB_TEST_HOST / TIDB_TEST_PORT select
the listener. TIDB_TEST_TENANT_A / TIDB_TEST_TENANT_B select the keyspaces.
TIDB_TEST_PD selects the PD whose keyspace-qualified objects the PD cases read.
The PD cases run DDL in both tenants and need each tenant's DDL owner to make
the PD writes; they compare PD's rule ranges byte for byte. The concurrent DDL
case needs both tenants' DDL owners on the node under test, and reads their
owner election keys from PD's etcd (TIDB_TEST_PD). `--self-test` runs the
offline checks of those guards over recorded responses.
Each case creates and removes its own databases. Use dedicated development
tenants with similar DDL histories for the physical table-ID collision case.
"""

import base64
import json
import os
import sys
import time
import urllib.parse
import urllib.request
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

try:
    import pymysql
except ImportError:  # --self-test needs no driver
    pymysql = None


class TenantSQLTests(unittest.TestCase):
    def connect(self, tenant, account="root", password=None):
        db = pymysql.connect(
            host=os.getenv("TIDB_TEST_HOST", "127.0.0.1"),
            port=int(os.getenv("TIDB_TEST_PORT", "4000")),
            user=tenant + "." + account,
            password=os.environ["TIDB_MULTI_KEYSPACE_DEV_ROOT_PASSWORD"] if password is None else password,
            autocommit=True, connect_timeout=10, read_timeout=40, write_timeout=15,
        )
        self.addCleanup(db.close)
        return db

    def setUp(self):
        self.tenants = (os.getenv("TIDB_TEST_TENANT_A", "keyspace1"),
                        os.getenv("TIDB_TEST_TENANT_B", "keyspace2"))
        self.assertNotEqual(*self.tenants)
        self.schema = "tenant_test_" + uuid.uuid4().hex
        self.clients = []
        for index, tenant in enumerate(self.tenants):
            cursor = self.connect(tenant).cursor()
            self.addCleanup(cursor.close)
            cursor.execute("CREATE DATABASE " + self.schema)
            self.addCleanup(cursor.execute, "DROP DATABASE " + self.schema)
            cursor.execute("USE " + self.schema)
            cursor.execute("CREATE TABLE t (id INT PRIMARY KEY, marker INT)")
            cursor.execute("INSERT INTO t VALUES (1, %s)", (index + 1,))
            self.clients.append(cursor)

    def marker(self, cursor):
        cursor.execute("SELECT marker FROM t WHERE id = 1")
        return cursor.fetchall()

    def test_new_sessions_read_their_own_committed_rows(self):
        for index in (1, 0):
            with self.connect(self.tenants[index]).cursor() as cursor:
                cursor.execute("USE " + self.schema)
                self.assertEqual(self.marker(cursor), ((index + 1,),))

    def test_rollback_and_commit_on_overlapping_keys(self):
        a, b = self.clients
        for cursor in self.clients:
            cursor.execute("BEGIN")
        a.execute("UPDATE t SET marker = 10 WHERE id = 1")
        b.execute("UPDATE t SET marker = 20 WHERE id = 1")
        self.assertEqual(self.marker(a), ((10,),))
        self.assertEqual(self.marker(b), ((20,),))
        b.execute("COMMIT")
        a.execute("ROLLBACK")
        self.assertEqual(self.marker(a), ((1,),))
        self.assertEqual(self.marker(b), ((20,),))

    def test_ddl_in_one_tenant_leaves_peer_table_readable(self):
        a, b = self.clients
        a.execute("DROP TABLE t")
        self.assertEqual(self.marker(b), ((2,),))
        a.execute("CREATE TABLE t (description VARCHAR(32))")
        a.execute("INSERT INTO t VALUES ('new schema')")
        a.execute("SELECT description FROM t")
        self.assertEqual(a.fetchall(), (("new schema",),))
        self.assertEqual(self.marker(b), ((2,),))

    def test_session_variables_and_prepared_names_are_local(self):
        for index, cursor in enumerate(self.clients):
            cursor.execute("SET @increment = %s", ((index + 1) * 10,))
            cursor.execute("PREPARE read_marker FROM "
                           "'SELECT marker + @increment FROM t WHERE id = 1'")
        for index in (1, 0):
            cursor = self.clients[index]
            cursor.execute("EXECUTE read_marker")
            self.assertEqual(cursor.fetchall(), (((index + 1) * 11,),))
        self.clients[0].execute("DEALLOCATE PREPARE read_marker")
        self.clients[1].execute("EXECUTE read_marker")
        self.assertEqual(self.clients[1].fetchall(), ((22,),))

    def test_deleting_rows_in_one_tenant_keeps_peer_rows(self):
        a, b = self.clients
        a.execute("DELETE FROM t WHERE id = 1")
        self.assertEqual(self.marker(a), ())
        self.assertEqual(self.marker(b), ((2,),))
        a.execute("INSERT INTO t VALUES (1, 101)")
        b.execute("UPDATE t SET marker = 202 WHERE id = 1")
        self.assertEqual(self.marker(a), ((101,),))
        self.assertEqual(self.marker(b), ((202,),))

    def test_read_snapshot_and_later_commit_in_same_tenant(self):
        a, b = self.clients
        a.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")
        self.assertEqual(self.marker(a), ((1,),))
        with self.connect(self.tenants[0]).cursor() as writer:
            writer.execute("USE " + self.schema)
            writer.execute("UPDATE t SET marker = 99 WHERE id = 1")
        self.assertEqual(self.marker(a), ((1,),))
        self.assertEqual(self.marker(b), ((2,),))
        a.execute("COMMIT")
        self.assertEqual(self.marker(a), ((99,),))

    def test_table_and_column_catalogs_only_show_local_objects(self):
        for name, cursor in zip(("alpha", "beta"), self.clients):
            cursor.execute(f"CREATE TABLE {name} (col_{name} INT)")
        for name, cursor in zip(("alpha", "beta"), self.clients):
            cursor.execute("SHOW TABLES")
            self.assertEqual({row[0] for row in cursor}, {"t", name})
            cursor.execute("SELECT table_name, column_name FROM information_schema.columns "
                           "WHERE table_schema = %s", (self.schema,))
            self.assertCountEqual(cursor.fetchall(), [
                ("t", "id"), ("t", "marker"), (name, "col_" + name),
            ])

    def test_private_database_is_visible_only_to_its_owner(self):
        private = self.schema + "_private"
        a, b = self.clients
        a.execute("CREATE DATABASE " + private)
        self.addCleanup(a.execute, "DROP DATABASE " + private)
        a.execute(f"CREATE TABLE {private}.only_here (id INT PRIMARY KEY)")
        a.execute(f"INSERT INTO {private}.only_here VALUES (37)")
        a.execute(f"SELECT id FROM {private}.only_here")
        self.assertEqual(a.fetchall(), ((37,),))
        for cursor, expected in ((a, ((private,),)), (b, ())):
            cursor.execute("SELECT schema_name FROM information_schema.schemata "
                           "WHERE schema_name = %s", (private,))
            self.assertEqual(cursor.fetchall(), expected)
        with self.assertRaises(pymysql.MySQLError) as missing:
            b.execute("USE " + private)
        self.assertEqual(missing.exception.args[0], 1049)
        self.assertEqual(self.marker(b), ((2,),))

    def test_unique_constraint_and_failed_statement_are_tenant_local(self):
        for cursor in self.clients:
            cursor.execute("CREATE TABLE tickets (id INT PRIMARY KEY, tag INT UNIQUE)")
            cursor.execute("INSERT INTO tickets VALUES (1, 100)")
        a, b = self.clients
        with self.assertRaises(pymysql.MySQLError) as duplicate:
            a.execute("INSERT INTO tickets VALUES (2, 100)")
        self.assertEqual(duplicate.exception.args[0], 1062)
        b.execute("UPDATE tickets SET tag = 200 WHERE id = 1")
        b.execute("INSERT INTO tickets VALUES (2, 100)")
        for cursor, expected in ((a, ((1, 100),)), (b, ((1, 200), (2, 100)))):
            cursor.execute("SELECT id, tag FROM tickets ORDER BY id")
            self.assertEqual(cursor.fetchall(), expected)

    def test_secondary_index_ranges_and_indexed_updates(self):
        for tenant_id, cursor in enumerate(self.clients, start=1):
            cursor.execute("CREATE TABLE indexed_rows "
                           "(id INT PRIMARY KEY, bucket INT, payload INT, INDEX by_bucket (bucket))")
            cursor.executemany("INSERT INTO indexed_rows VALUES (%s, %s, %s)",
                               [(i, i // 2, 100 * tenant_id + i) for i in range(8)])
        self.clients[0].execute("UPDATE indexed_rows SET bucket = 9 WHERE id = 3")
        for tenant_id, cursor in enumerate(self.clients, start=1):
            query = ("SELECT id, payload FROM indexed_rows FORCE INDEX (by_bucket) "
                     "WHERE bucket BETWEEN 1 AND 2 ORDER BY id")
            cursor.execute("EXPLAIN " + query)
            self.assertTrue(any("IndexRangeScan" in row[0] and "by_bucket" in row[3]
                                for row in cursor.fetchall()))
            cursor.execute(query)
            ids = [2, 4, 5] if tenant_id == 1 else [2, 3, 4, 5]
            self.assertEqual(cursor.fetchall(), tuple((i, 100 * tenant_id + i) for i in ids))

    def test_join_results_after_truncate_and_reinsert(self):
        for cursor in self.clients:
            cursor.execute("CREATE TABLE detail (id INT PRIMARY KEY, qty INT)")
        a, b = self.clients
        a.execute("INSERT INTO detail VALUES (1, 10)")
        b.execute("INSERT INTO detail VALUES (1, 20)")
        query = "SELECT t.marker, detail.qty FROM t JOIN detail ON t.id = detail.id"
        a.execute("TRUNCATE TABLE detail")
        a.execute(query)
        self.assertEqual(a.fetchall(), ())
        b.execute(query)
        self.assertEqual(b.fetchall(), ((2, 20),))
        a.execute("INSERT INTO detail VALUES (1, 30)")
        for cursor, expected in ((a, (1, 30)), (b, (2, 20))):
            cursor.execute(query)
            self.assertEqual(cursor.fetchall(), (expected,))

    def test_tenant_accounts_with_independent_table_grants(self):
        # The logical account name and schema match. Credentials and grants differ.
        account = "u" + uuid.uuid4().hex[:12]
        passwords = [uuid.uuid4().hex for _ in self.tenants]
        for index, (tenant, admin) in enumerate(zip(self.tenants, self.clients)):
            user = tenant + "." + account
            admin.execute("CREATE USER %s@'%%' IDENTIFIED BY %s", (user, passwords[index]))
            self.addCleanup(admin.execute, "DROP USER %s@'%%'", (user,))
            privileges = "SELECT" if index == 0 else "SELECT, UPDATE"
            admin.execute(f"GRANT {privileges} ON {self.schema}.t TO %s@'%%'", (user,))

        for index, tenant in enumerate(self.tenants):
            with self.assertRaises(pymysql.MySQLError) as denied:
                self.connect(tenant, account, passwords[1 - index])
            self.assertEqual(denied.exception.args[0], 1045)
            client = self.connect(tenant, account, passwords[index]).cursor()
            self.addCleanup(client.close)
            client.execute("USE " + self.schema)
            self.assertEqual(self.marker(client), ((index + 1,),))
            if index == 0:
                with self.assertRaises(pymysql.MySQLError) as denied:
                    client.execute("UPDATE t SET marker = 19 WHERE id = 1")
                self.assertEqual(denied.exception.args[0], 8121)
            else:
                client.execute("UPDATE t SET marker = 29 WHERE id = 1")
        self.assertEqual(self.marker(self.clients[0]), ((1,),))
        self.assertEqual(self.marker(self.clients[1]), ((29,),))

    def test_identical_physical_table_ids_keep_row_and_index_keys_separate(self):
        def table_id(cursor, name):
            cursor.execute("SELECT tidb_table_id FROM information_schema.tables "
                           "WHERE table_schema = %s AND table_name = %s", (self.schema, name))
            value, = cursor.fetchone()
            return int(value)

        # Exercise a genuine collision using only DDL inside our scratch schemas.
        # Each CREATE normally consumes a table ID and job ID. A DROP consumes
        # a job ID and lets the two sequences meet if their parities differ.
        names = ["t", "t"]
        ids = [table_id(cursor, "t") for cursor in self.clients]
        for step in range(24):
            if ids[0] == ids[1]:
                break
            lag = 0 if ids[0] < ids[1] else 1
            cursor = self.clients[lag]
            if abs(ids[0] - ids[1]) % 2:
                cursor.execute("DROP TABLE " + names[lag])
            names[lag] = "collision_" + str(step)
            cursor.execute(f"CREATE TABLE {names[lag]} (id INT PRIMARY KEY, marker INT)")
            ids[lag] = table_id(cursor, names[lag])
        self.assertEqual(*ids, msg="Use dedicated tenants with similar DDL histories for this fixture")

        index_ids = []
        for index, (cursor, name) in enumerate(zip(self.clients, names)):
            cursor.execute(f"DELETE FROM {name}")
            cursor.execute(f"CREATE UNIQUE INDEX by_marker ON {name} (marker)")
            cursor.execute("SELECT index_id FROM information_schema.tidb_indexes "
                           "WHERE table_schema = %s AND table_name = %s AND key_name = 'by_marker'",
                           (self.schema, name))
            index_id, = cursor.fetchone()
            index_ids.append(int(index_id))
            cursor.execute(f"INSERT INTO {name} VALUES (1, 70), (2, %s)", (80 + index,))
        self.assertEqual(*index_ids)
        for index, (cursor, name) in enumerate(zip(self.clients, names)):
            cursor.execute(f"SELECT id, marker FROM {name} ORDER BY id")
            self.assertEqual(cursor.fetchall(), ((1, 70), (2, 80 + index)))
        a, b = self.clients
        a.execute(f"DELETE FROM {names[0]} WHERE marker = 70")
        for cursor, name, expected in ((a, names[0], ()), (b, names[1], ((1,),))):
            cursor.execute(f"SELECT id FROM {name} FORCE INDEX (by_marker) WHERE marker = 70")
            self.assertEqual(cursor.fetchall(), expected)

    def test_concurrent_updates_use_independent_rows(self):
        ready = Barrier(2)

        def increment(cursor, step):
            ready.wait(timeout=10)
            for _ in range(4):
                cursor.execute("UPDATE t SET marker = marker + %s WHERE id = 1", (step,))

        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(increment, cursor, step)
                    for cursor, step in zip(self.clients, (1, 10))]
            for job in jobs:
                job.result()
        self.assertEqual(self.marker(self.clients[0]), ((5,),))
        self.assertEqual(self.marker(self.clients[1]), ((42,),))

    # Phase 3e (design §6.8): diagnostics from process-wide owners.

    def scalar(self, cursor, sql, args=None):
        cursor.execute(sql, args)
        row = cursor.fetchone()
        return row[0] if row else None

    def test_statement_summary_rows_are_tenant_local(self):
        a, b = self.clients
        alias = "probe_" + uuid.uuid4().hex[:12]
        for cursor, runs in ((a, 2), (b, 1)):
            for _ in range(runs):
                cursor.execute(f"SELECT 1 AS {alias}")
                cursor.fetchall()
        for cursor, want in ((a, 2), (b, 1)):
            for table in ("statements_summary", "statements_summary_history",
                          "cluster_statements_summary"):
                got = self.scalar(cursor, f"SELECT SUM(exec_count) FROM information_schema.{table} "
                                          "WHERE digest_text LIKE %s", ("%" + alias + "%",))
                self.assertEqual(int(got), want, table)
            self.assertEqual(self.scalar(cursor, "SELECT COUNT(*) FROM information_schema."
                                                 "statements_summary_evicted"), 0)

    def test_slow_query_entries_are_tenant_local(self):
        markers = ["slow_" + uuid.uuid4().hex[:12] for _ in self.clients]
        for cursor, marker in zip(self.clients, markers):
            # The marker is an alias, not a literal: tidb_redact_log defaults
            # ON (Go 47dc1214658) and the slow log then shows literals as `?`.
            cursor.execute(f"SELECT SLEEP(0.4) AS {marker}")
            cursor.fetchall()
        for cursor, own, other in zip(self.clients, markers, reversed(markers)):
            for table in ("slow_query", "cluster_slow_query"):
                # The probe passes the marker reversed, so a probe that is itself slow does not
                # add the marker to this tenant's slow log.
                count = lambda marker: self.scalar(
                    cursor, f"SELECT COUNT(*) FROM information_schema.{table} "
                            "WHERE query LIKE CONCAT('%%', REVERSE(%s), '%%')",
                    (marker[::-1],))
                self.assertEqual(count(own), 1, table)
                self.assertEqual(count(other), 0, table)
            cursor.execute("ADMIN SHOW SLOW RECENT 200")
            texts = " ".join(str(row[0]) for row in cursor.fetchall())
            self.assertIn(own, texts)
            self.assertNotIn(other, texts)

    def test_show_status_is_tenant_local(self):
        a, b = self.clients
        status = lambda cursor: (cursor.execute("SHOW STATUS LIKE 'ddl_schema_version'"),
                                 cursor.fetchall()[0][1])[1]
        before = status(a), status(b)
        a.execute("CREATE TABLE status_probe (id INT)")
        self.assertNotEqual(status(a), before[0])
        self.assertEqual(status(b), before[1])

    def test_lock_waits_deadlocks_and_transactions_are_tenant_local(self):
        a, b = self.clients
        a.execute("INSERT INTO t VALUES (2, 1)")
        holder = self.connect(self.tenants[0]).cursor()
        waiter = self.connect(self.tenants[0]).cursor()
        for cursor in (holder, waiter):
            cursor.execute("USE " + self.schema)
            cursor.execute("SET innodb_lock_wait_timeout = 20")
        holder.execute("BEGIN PESSIMISTIC")
        holder.execute("SELECT 1 AS trx_probe")
        holder.execute("UPDATE t SET marker = 3 WHERE id = 1")
        holder_ts = self.scalar(holder, "SELECT @@tidb_current_ts")
        waiter.execute("BEGIN PESSIMISTIC")
        waiter.execute("UPDATE t SET marker = 4 WHERE id = 2")
        with ThreadPoolExecutor(max_workers=1) as pool:
            blocked = pool.submit(waiter.execute, "UPDATE t SET marker = 4 WHERE id = 1")
            waits = 0
            for _ in range(50):
                waits = self.scalar(a, "SELECT COUNT(*) FROM information_schema.data_lock_waits "
                                       "WHERE current_holding_trx_id = %s", (holder_ts,))
                if waits:
                    break
                time.sleep(0.1)
            self.assertGreater(waits, 0, "the tenant sees its own lock wait")
            self.assertEqual(self.scalar(b, "SELECT COUNT(*) FROM information_schema.data_lock_waits"), 0)
            self.assertEqual(self.scalar(b, "SELECT COUNT(*) FROM information_schema.cluster_tidb_trx "
                                            "WHERE id = %s", (holder_ts,)), 0)
            # Close the cycle: the holder now waits for the waiter's row 2.
            with self.assertRaises(pymysql.err.OperationalError) as raised:
                holder.execute("UPDATE t SET marker = 5 WHERE id = 2")
                blocked.result(timeout=30)
            self.assertEqual(raised.exception.args[0], 1213)
            try:
                blocked.result(timeout=30)
            except pymysql.err.MySQLError:
                pass
        for cursor in (holder, waiter):
            cursor.execute("ROLLBACK")
        deadlock = lambda cursor: self.scalar(
            cursor, "SELECT COUNT(*) FROM information_schema.deadlocks "
                    "WHERE try_lock_trx_id = %s OR trx_holding_lock = %s", (holder_ts, holder_ts))
        self.assertGreater(deadlock(a), 0, "the tenant sees its own deadlock")
        self.assertEqual(deadlock(b), 0)

    def test_concurrent_ddl_keeps_each_tenants_schema(self):
        """Phase 3d's gate, live: both tenants alter their same-named table
        at once and plan with asynchronous statistics loads (job-ID and
        table-ID keyed state on a node), and each keeps only its own
        schema, rows and job history. Both jobs must run on this node:
        each tenant's DDL owner is this node, by one unbroken election from
        before the ALTERs to after them (`require_local_owners`), checked
        after the schema and history so a failed run still shows them.
        ADD INDEX and ANALYZE are left to the serial test
        `two_keyspaces_run_ddl_with_colliding_ids_at_once` (an older
        playground peer runs neither this node's reorganization nor its
        ANALYZE broadcast)."""
        before = [self.ddl_owner_sample(tenant, cursor) for tenant, cursor in zip(self.tenants, self.clients)]

        def alter(index):
            cursor = self.connect(self.tenants[index]).cursor()
            cursor.execute("USE " + self.schema)
            cursor.execute("SET tidb_stats_load_sync_wait = 0")
            cursor.execute("INSERT INTO t VALUES " + ", ".join("(%d, %d)" % (10 + i, index + 1) for i in range(index + 2)))
            for round_ in range(2):
                cursor.execute("ALTER TABLE t ADD COLUMN c_t%d_%d INT" % (index, round_))
                cursor.execute("SELECT * FROM t WHERE marker = %d AND id > 0" % (index + 1))
                cursor.fetchall()

        with ThreadPoolExecutor(2) as pool:
            list(pool.map(alter, (0, 1)))
        for index, cursor in enumerate(self.clients):
            other = 1 - index
            cursor.execute("SHOW COLUMNS FROM t")
            columns = [row[0] for row in cursor.fetchall()]
            self.assertEqual(columns, ["id", "marker", "c_t%d_0" % index, "c_t%d_1" % index])
            rows = 1 + index + 2
            self.assertEqual(self.scalar(cursor, "SELECT COUNT(*) FROM t"), rows)
            cursor.execute("SELECT query FROM information_schema.ddl_jobs WHERE db_name = %s AND table_name = 't' "
                           "AND query LIKE 'ALTER TABLE t ADD%%'", (self.schema,))
            queries = [row[0] for row in cursor.fetchall()]
            self.assertEqual(len(queries), 2, queries)
            self.assertTrue(all("_t%d_" % index in query and "_t%d_" % other not in query for query in queries),
                            queries)
        after = [self.ddl_owner_sample(tenant, cursor) for tenant, cursor in zip(self.tenants, self.clients)]
        require_local_owners(self.tenants, before, after)

    def test_process_wide_sources_are_refused_or_empty(self):
        for cursor in self.clients:
            with self.assertRaises(pymysql.err.MySQLError) as raised:
                cursor.execute("SELECT * FROM metrics_schema.up")
            self.assertEqual(raised.exception.args[0], 1235)

    def test_client_errors_are_counted_per_tenant(self):
        """Each tenant fails a different way; a flush clears its own only."""
        failing = (("SELECT * FROM no_such_table", 1146), ("SELECT no_such_column FROM t", 1054))
        numbers = "SELECT error_number, error_count FROM information_schema.client_errors_summary_global"
        for cursor in self.clients:
            cursor.execute("FLUSH CLIENT_ERRORS_SUMMARY")
        for cursor, (sql, number) in zip(self.clients, failing):
            with self.assertRaises(pymysql.err.MySQLError) as raised:
                cursor.execute(sql)
            self.assertEqual(raised.exception.args[0], number)
        for cursor, (_, number) in zip(self.clients, failing):
            cursor.execute(numbers)
            self.assertEqual(dict(cursor.fetchall()), {number: 1})
        self.clients[0].execute("FLUSH CLIENT_ERRORS_SUMMARY")
        self.clients[0].execute(numbers)
        self.assertEqual(self.clients[0].fetchall(), ())
        self.clients[1].execute(numbers)
        self.assertEqual(len(self.clients[1].fetchall()), 1)

    def test_cluster_log_shows_the_tenants_own_records(self):
        """Each tenant's DDL is in its own CLUSTER_LOG and not in the other's."""
        marks = ["log_mark_" + uuid.uuid4().hex for _ in self.clients]
        for cursor, mark in zip(self.clients, marks):
            cursor.execute("CREATE TABLE %s (id INT)" % mark)
        # CLUSTER_LOG takes its time range from literals only: its `time` is a string.
        search = ("SELECT type, message FROM information_schema.cluster_log "
                  "WHERE time > %s AND time < %s AND message LIKE %s")
        for index, cursor in enumerate(self.clients):
            cursor.execute("SELECT CAST(NOW() - INTERVAL 5 MINUTE AS CHAR), CAST(NOW() + INTERVAL 1 MINUTE AS CHAR)")
            bounds = cursor.fetchone()
            cursor.execute(search, (*bounds, "%" + marks[index] + "%"))
            rows = cursor.fetchall()
            self.assertTrue(rows, self.tenants[index])
            self.assertEqual({kind for kind, _ in rows}, {"tidb"})
            cursor.execute(search, (*bounds, "%" + marks[1 - index] + "%"))
            self.assertEqual([message for _, message in cursor.fetchall() if "CREATE TABLE" in message], [])


    def pd_get(self, path, body=None):
        """PD's JSON answer at `path`, a POST of `body` with one."""
        url = os.getenv("TIDB_TEST_PD", "http://127.0.0.1:2379") + path
        request = urllib.request.Request(url) if body is None else urllib.request.Request(
            url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.load(response)

    def keyspace_id(self, tenant):
        return self.pd_get("/pd/api/v2/keyspaces/" + urllib.parse.quote(tenant))["id"]

    def ddl_owner(self, cursor):
        """The address of the tenant's DDL owner (ADMIN SHOW DDL)."""
        cursor.execute("ADMIN SHOW DDL")
        return cursor.fetchone()[2]

    def ddl_owner_sample(self, tenant, cursor):
        """The tenant's DDL owner ID, its address and this node's DDL ID
        (ADMIN SHOW DDL's OWNER_ID, OWNER_ADDRESS and SELF_ID), then the
        winner of its DDL owner election in PD's etcd (`ddl_election`)."""
        cursor.execute("ADMIN SHOW DDL")
        row = cursor.fetchone()
        return row[1], row[2], row[4], self.ddl_election(tenant)

    def ddl_election(self, tenant):
        """The winner of the tenant's DDL owner election as TiDB's owner
        manager reads it (Go `getOwnerInfo`: the first key by create
        revision under the owner prefix), through PD's etcd JSON gateway:
        `winning_election`'s key, create revision and owner ID."""
        prefix = ddl_owner_election_prefix(self.keyspace_id(tenant))
        encode = lambda key: base64.b64encode(key).decode()
        return winning_election(self.pd_get("/v3/kv/range", {
            "key": encode(prefix), "range_end": encode(prefix_range_end(prefix)),
            "sort_order": "ASCEND", "sort_target": "CREATE", "limit": 1}))

    def run_pd_ddl(self, index, sql, owners):
        """Runs DDL that writes PD in tenant `index` until it succeeds, and
        records the tenant's DDL owner, whose job step made the PD write."""
        cursor = self.clients[index]
        owners[self.tenants[index]] = self.ddl_owner(cursor)
        run_ddl_until_success(cursor.execute, sql)

    def test_resource_groups_are_tenant_local(self):
        """Phase 3b: both tenants create a group of the same name, each on
        its own DDL owner; PD keeps it under each one's keyspace, and no
        other tenant reads it."""
        name = "rg_" + uuid.uuid4().hex[:12]
        owners = {}
        for index, cursor in enumerate(self.clients):
            self.addCleanup(cursor.execute, "DROP RESOURCE GROUP IF EXISTS " + name)
            self.run_pd_ddl(index, "CREATE RESOURCE GROUP IF NOT EXISTS %s RU_PER_SEC = %d"
                            % (name, 100 * (index + 1)), owners)
        require_owner_coverage(self.tenants, owners)
        for index, (tenant, cursor) in enumerate(zip(self.tenants, self.clients)):
            want = [100 * (index + 1)]
            cursor.execute("SELECT ru_per_sec FROM information_schema.resource_groups WHERE name = %s", (name,))
            self.assertEqual([int(row[0]) for row in cursor.fetchall()], want, tenant)
            groups = self.pd_get("/resource-manager/api/v1/config/groups?keyspace_name="
                                 + urllib.parse.quote(tenant))
            pd_ru = [group["r_u_settings"]["r_u"]["settings"]["fill_rate"]
                     for group in groups if group["name"] == name]
            self.assertEqual(pd_ru, want, tenant)

    def test_attributes_are_tenant_local(self):
        """Phase 3b: the same table gets a label rule in PD per tenant, named
        by its keyspace and ranged over exactly its keyspace's table bytes,
        and each tenant's ATTRIBUTES lists only its own."""
        options = ("deny", "allow")
        owners = {}
        for index, cursor in enumerate(self.clients):
            self.addCleanup(cursor.execute, "ALTER TABLE t ATTRIBUTES = DEFAULT")
            self.run_pd_ddl(index, "ALTER TABLE t ATTRIBUTES = 'merge_option=%s'" % options[index], owners)
        keyspace_ids = [self.keyspace_id(tenant) for tenant in self.tenants]
        table_ids = [self.scalar(cursor, "SELECT tidb_table_id FROM information_schema.tables "
                                         "WHERE table_schema = %s AND table_name = 't'", (self.schema,))
                     for cursor in self.clients]
        for index, cursor in enumerate(self.clients):
            cursor.execute("SELECT id, attributes FROM information_schema.attributes WHERE id LIKE %s",
                           ("%" + self.schema + "%",))
            self.assertEqual(cursor.fetchall(),
                             (("schema/%s/t" % self.schema, '"merge_option=%s"' % options[index]),),
                             self.tenants[index])
        rules = [rule for rule in self.pd_get("/pd/api/v1/config/region-label/rules") if self.schema in rule["id"]]
        verify_label_rules(self.tenants, owners, keyspace_ids, table_ids, self.schema, options, rules)

    def test_placement_policies_are_tenant_local(self):
        """Phase 3b: both tenants create a policy of the same name and read
        only their own, and attach it to a table on their own DDL owner,
        whose bundle PD keeps as keyspace-<id>-TiDB_DDL_<table id> over the
        table's keyspace bytes. ALTER RANGE global puts each tenant's range
        bundle under its keyspace, keyspace-<id>-TiDB_GLOBAL, over its whole
        keyspace; each tenant's previous global policy is put back."""
        name = "pp_" + uuid.uuid4().hex[:12]
        bundle = lambda group: self.pd_get("/pd/api/v1/config/placement-rule/" + group)
        ids = [self.keyspace_id(tenant) for tenant in self.tenants]
        owners = {}
        for index, cursor in enumerate(self.clients):
            cursor.execute("CREATE PLACEMENT POLICY %s FOLLOWERS = %d" % (name, index + 1))
            self.addCleanup(cursor.execute, "DROP PLACEMENT POLICY IF EXISTS " + name)
        # Every tenant's previous global policy goes back, whichever tenant
        # fails, before any of them changes it.
        for index, cursor in enumerate(self.clients):
            previous = range_policy(bundle("keyspace-%d-TiDB_GLOBAL" % ids[index]))
            self.addCleanup(cursor.execute, "ALTER RANGE global PLACEMENT POLICY " + previous)
        for index, cursor in enumerate(self.clients):
            self.addCleanup(cursor.execute, "DROP TABLE IF EXISTS tp")
            self.run_pd_ddl(index, "CREATE TABLE IF NOT EXISTS tp (id INT) PLACEMENT POLICY = " + name, owners)
        require_owner_coverage(self.tenants, owners)
        for index, cursor in enumerate(self.clients):
            table_id = self.scalar(cursor, "SELECT tidb_table_id FROM information_schema.tables "
                                           "WHERE table_schema = %s AND table_name = 'tp'", (self.schema,))
            group = "keyspace-%d-TiDB_DDL_%d" % (ids[index], table_id)
            verify_bundle(bundle(group), group, index + 2, table_range(ids[index], table_id))
        for index, cursor in enumerate(self.clients):
            self.assertEqual(self.scalar(cursor, "SELECT followers FROM information_schema.placement_policies "
                                                 "WHERE policy_name = %s", (name,)), index + 1)
            cursor.execute("ALTER RANGE global PLACEMENT POLICY " + name)
        for index, cursor in enumerate(self.clients):
            group = "keyspace-%d-TiDB_GLOBAL" % ids[index]
            verify_bundle(bundle(group), group, index + 2, keyspace_range(ids[index]))
            cursor.execute("SHOW PLACEMENT")
            self.assertIn(("RANGE TiDB_GLOBAL", "FOLLOWERS=%d" % (index + 1)),
                          [row[:2] for row in cursor.fetchall()])

    def test_region_tables_are_tenant_local(self):
        """A tenant sees its own table's region and no region outside its
        keyspace, with no filter, by store and by the peer's region ID."""
        columns = "SELECT region_id, start_key, end_key FROM information_schema.tikv_region_status"
        own = []
        for index, cursor in enumerate(self.clients):
            low, high = (bound.upper() for bound in keyspace_range(self.keyspace_id(self.tenants[index])))
            cursor.execute(columns)
            rows = cursor.fetchall()
            self.assertTrue(rows, self.tenants[index])
            for region, start, end in rows:
                self.assertTrue(low <= start < end <= high, (self.tenants[index], region, start, end))
            cursor.execute(columns + " WHERE db_name = %s AND table_name = 't' AND is_index = 0", (self.schema,))
            self.assertTrue(cursor.fetchall(), "%s finds no region of its own table" % self.tenants[index])
            cursor.execute("SELECT DISTINCT region_id FROM information_schema.tikv_region_peers")
            own.append({region for (region,) in cursor.fetchall()})
            self.assertEqual(own[-1], {region for region, _, _ in rows})
        # A region both keyspaces have keys in is each one's.
        for index, cursor in enumerate(self.clients):
            for region in sorted(own[1 - index] - own[index])[:3]:
                cursor.execute("SELECT * FROM information_schema.tikv_region_peers WHERE region_id = %s", (region,))
                self.assertEqual(cursor.fetchall(), (), self.tenants[index])

    def test_hot_regions_are_tenant_local(self):
        for cursor in self.clients:
            cursor.execute("SELECT DISTINCT db_name FROM information_schema.tidb_hot_regions")
            hot = {name for (name,) in cursor.fetchall() if name}
            cursor.execute("SELECT DISTINCT db_name FROM information_schema.tidb_hot_regions_history "
                           "WHERE update_time > NOW() - INTERVAL 1 HOUR AND update_time < NOW()")
            hot |= {name for (name,) in cursor.fetchall() if name}
            cursor.execute("SELECT schema_name FROM information_schema.schemata")
            self.assertLessEqual({name.lower() for name in hot}, {name.lower() for (name,) in cursor.fetchall()})

    def test_table_distribution_is_tenant_local(self):
        """Both tenants distribute a table of the same name at once; each
        lists and cancels only its own job, and PD keeps the job over the
        tenant's own key range."""
        jobs = []
        for cursor in self.clients:
            cursor.execute("DISTRIBUTE TABLE t RULE = 'leader-scatter' ENGINE = 'tikv'")
            jobs.append(cursor.fetchall()[0][0])
        self.assertNotEqual(jobs[0], jobs[1])
        for index, cursor in enumerate(self.clients):
            cursor.execute("SHOW DISTRIBUTION JOBS")
            rows = cursor.fetchall()
            listed = {row[0]: row[1:3] for row in rows}
            self.assertEqual(listed.get(jobs[index]), (self.schema, "t"))
            self.assertNotIn(jobs[1 - index], listed)
            with self.assertRaises(pymysql.err.MySQLError):
                cursor.execute("CANCEL DISTRIBUTION JOB %d" % jobs[1 - index])
            cursor.execute("SHOW TABLE t DISTRIBUTIONS")
            self.assertTrue(cursor.fetchall())

    def test_pd_objects_without_a_keyspace_are_refused(self):
        """TiFlash rules and PD's affinity groups are keyed by bare table IDs:
        refused per tenant."""
        for cursor in self.clients:
            for sql in ("ALTER TABLE t SET TIFLASH REPLICA 1",
                        "SHOW AFFINITY"):
                with self.assertRaises(pymysql.err.MySQLError) as raised:
                    cursor.execute(sql)
                self.assertEqual(raised.exception.args[0], 1235, sql)


def is_split_decode_error(error):
    """The client-visible error of a read that met a region split whose new
    bounds it could not decode ("invalid marker byte")."""
    args = getattr(error, "args", ())
    return len(args) >= 2 and args[0] == 1105 and "invalid marker byte" in str(args[1])


def run_ddl_until_success(execute, sql, attempts=5, interval=1.0):
    """Runs `sql` (idempotent DDL) until it answers success. A statement that
    failed with the split decode error is retried; it must still end in a
    successful response: catalog state that appears after a failed response
    is not success."""
    for attempt in range(attempts):
        try:
            execute(sql)
            return
        except Exception as error:  # pymysql's OperationalError
            if not is_split_decode_error(error) or attempt == attempts - 1:
                raise AssertionError("%s did not succeed: %r" % (sql, error))
            time.sleep(interval)


def require_owner_coverage(tenants, owners):
    """Every tenant's DDL ran on its own DDL owner (`owners`: tenant to the
    owner that ran it): a case that exercised one tenant's owner only proves
    nothing about the other's."""
    missing = [tenant for tenant in tenants if not owners.get(tenant)]
    if missing:
        raise AssertionError("no DDL ran on the DDL owner of %s (exercised: %r)" % (missing, owners))


DDL_OWNER_KEY = "/tidb/ddl/fg/owner"


def ddl_owner_election_prefix(keyspace_id):
    """A keyspace's DDL owner election prefix in PD's etcd: the owner
    manager's etcd client is namespaced by `/keyspaces/tidb/<keyspace id>`
    (Go `keyspace.MakeKeyspaceEtcdNamespace`), and each candidate campaigns
    `/tidb/ddl/fg/owner/<lease hex>` there."""
    return ("/keyspaces/tidb/%d%s" % (keyspace_id, DDL_OWNER_KEY)).encode()


def prefix_range_end(prefix):
    """Go `clientv3.GetPrefixRangeEnd`."""
    end = bytearray(prefix)
    for index in reversed(range(len(end))):
        if end[index] < 0xFF:
            end[index] += 1
            return bytes(end[:index + 1])
    return b"\x00"


def winning_election(response):
    """The election's winner in etcd's `/v3/kv/range` answer sorted by
    create revision, ascending: its key, create revision and the owner ID
    its value carries (Go `splitOwnerValues`: `<owner ID>_<op>`), None
    without a candidate."""
    kvs = response.get("kvs") or []
    if not kvs:
        return None
    value = base64.b64decode(kvs[0].get("value", "")).decode()
    return (base64.b64decode(kvs[0]["key"]).decode(), int(kvs[0].get("create_revision", 0)),
            value.split("_")[0])


def require_local_owners(tenants, before, after):
    """Both tenants' DDL jobs between the two samples ran on the node under
    test. `before`, `after`: per tenant, ADMIN SHOW DDL's owner ID, owner
    address and the node's own DDL ID, and `winning_election`'s answer.

    Each sample must name an owner ID, address and self ID (ADMIN SHOW DDL's
    fallback row on a node without an owner manager, job history store or
    server-info syncer names empty ones, or itself), the owner must be this
    node and the election's winner must be that owner. Each tenant's sample
    must not change: the same winning key at the same create revision at
    both ends means one campaign of this node held the election throughout,
    so its owner ran every job in between. An election lost and won back
    re-creates the key at a later revision, even under the same lease."""
    if not len(tenants) == len(before) == len(after):
        raise AssertionError("samples of %d and %d tenants for %r" % (len(before), len(after), tenants))
    problems = []
    for tenant, first, last in zip(tenants, before, after):
        for when, (owner_id, address, self_id, election) in (("before", first), ("after", last)):
            if not (owner_id and address and self_id):
                problems.append("%s %s: no DDL owner identity (owner %r at %r, this node %r)"
                                % (tenant, when, owner_id, address, self_id))
            elif owner_id != self_id:
                problems.append("%s %s: owner %s at %s, this node %s" % (tenant, when, owner_id, address, self_id))
            if not election or not all(election):
                problems.append("%s %s: no DDL owner election winner (%r)" % (tenant, when, election))
            elif election[2] != owner_id:
                problems.append("%s %s: election key %s (create revision %d) is %s's, owner %s"
                                % (tenant, when, election[0], election[1], election[2], owner_id))
        if first != last:
            problems.append("%s: the DDL owner changed between the samples: %r, then %r" % (tenant, first, last))
    if problems:
        raise AssertionError("a tenant's DDL jobs are not shown to have run on this node: " + "; ".join(problems))


def encode_bytes(key):
    """Go `codec.EncodeBytes`: memcomparable groups of eight bytes."""
    out = bytearray()
    for index in range(0, len(key) + 1, 8):
        group = key[index:index + 8]
        pad = 8 - len(group)
        out += group + b"\x00" * pad + bytes([0xFF - pad])
    return bytes(out)


def table_prefix(table_id):
    """Go `tablecodec.GenTablePrefix`."""
    return b"t" + ((table_id ^ (1 << 63)) & ((1 << 64) - 1)).to_bytes(8, "big")


def keyspace_prefix(keyspace_id):
    """The API-V2 transaction prefix of a keyspace."""
    return b"x" + keyspace_id.to_bytes(3, "big")


def table_range(keyspace_id, table_id):
    """The hex region range a keyspace's label rule or table bundle covers
    (`codec.EncodeRegionRange` of the table prefix up to the next table's)."""
    prefix = keyspace_prefix(keyspace_id)
    return (encode_bytes(prefix + table_prefix(table_id)).hex(),
            encode_bytes(prefix + table_prefix(table_id + 1)).hex())


def keyspace_range(keyspace_id):
    """The hex region range of a whole keyspace (the global range)."""
    return (encode_bytes(keyspace_prefix(keyspace_id)).hex(),
            encode_bytes(keyspace_prefix(keyspace_id + 1)).hex())


def range_policy(bundle):
    """The policy a range bundle's first rule names (`<policy>_rule_...`),
    `default` without one."""
    rules = (bundle or {}).get("rules") or []
    rule_id = rules[0]["id"] if rules else ""
    position = rule_id.rfind("_rule_")
    return rule_id[:position] if position > 0 else "default"


def verify_label_rules(tenants, owners, keyspace_ids, table_ids, schema, options, rules):
    """PD's label rules of the case: one per tenant, ran on its owner,
    `keyspace/<id>/schema/<db>/t`, labelled with the tenant's option and
    ranged over exactly the tenant's table bytes."""
    require_owner_coverage(tenants, owners)
    by_id = {rule["id"]: rule for rule in rules}
    want = {"keyspace/%d/schema/%s/t" % (keyspace_id, schema): index
            for index, keyspace_id in enumerate(keyspace_ids)}
    if sorted(by_id) != sorted(want):
        raise AssertionError("PD's label rules %r, want %r" % (sorted(by_id), sorted(want)))
    for rule_id, index in want.items():
        rule = by_id[rule_id]
        if {"key": "merge_option", "value": options[index]} not in rule.get("labels", []):
            raise AssertionError("%s labels %r" % (rule_id, rule.get("labels")))
        ranges = [(item["start_key"], item["end_key"]) for item in rule.get("data") or []]
        expected = [table_range(keyspace_ids[index], table_ids[index])]
        if ranges != expected:
            raise AssertionError("%s ranges %r, want %r" % (rule_id, ranges, expected))


def verify_bundle(bundle, group, peers, expected_range):
    """A bundle of PD's: its rules are the group's, place `peers` peers and
    range over exactly `expected_range`."""
    rules = (bundle or {}).get("rules") or []
    if not rules:
        raise AssertionError("PD holds no rules under %s" % group)
    if {rule["group_id"] for rule in rules} != {group}:
        raise AssertionError("%s rules of groups %r" % (group, {rule["group_id"] for rule in rules}))
    if sum(rule["count"] for rule in rules) != peers:
        raise AssertionError("%s places %d peers, want %d" % (group, sum(rule["count"] for rule in rules), peers))
    for rule in rules:
        if (rule["start_key"], rule["end_key"]) != expected_range:
            raise AssertionError("%s rule %s ranges %r, want %r"
                                 % (group, rule["id"], (rule["start_key"], rule["end_key"]), expected_range))


class SelfTests(unittest.TestCase):
    """Offline checks that the guards reject what must not pass, over
    recorded responses (`--self-test`; no listener or PD needed)."""

    tenants = ("keyspace1", "keyspace2")

    def test_one_owner_coverage_is_rejected(self):
        with self.assertRaises(AssertionError):
            require_owner_coverage(self.tenants, {"keyspace2": "127.0.0.1:4000"})
        require_owner_coverage(self.tenants, {"keyspace1": "127.0.0.1:4001", "keyspace2": "127.0.0.1:4000"})

    # ADMIN SHOW DDL on port 4000 of the playground (2026-11-27), with
    # made-up election keys in the shape `winning_election` answers:
    # keyspace1's DDL owner is the node on port 4002.
    here_id = "6f72a98e-8367-4c90-8d0b-f0c7c25b0929"
    remote_id = "42414255-8ead-410e-81aa-adb27f8a32b0"
    local_id = "45358760-1005-4fb9-9766-9b756fb80b91"
    here = (here_id, "127.0.0.1:4000", here_id, ("/keyspaces/tidb/2/tidb/ddl/fg/owner/3c6b9a1f0d2e4a01", 812, here_id))
    remote = (remote_id, "127.0.0.1:4002", local_id, ("/keyspaces/tidb/1/tidb/ddl/fg/owner/3c6b9a1f0d2e4b07", 640, remote_id))
    local = (local_id, "127.0.0.1:4000", local_id, ("/keyspaces/tidb/1/tidb/ddl/fg/owner/3c6b9a1f0d2e4a02", 701, local_id))

    def rejected(self, before, after, reason=""):
        """`require_local_owners` rejects the samples, for `reason`."""
        with self.assertRaises(AssertionError) as raised:
            require_local_owners(self.tenants, before, after)
        self.assertIn(reason, str(raised.exception))

    def test_a_remote_ddl_owner_is_rejected(self):
        here, remote, local = self.here, self.remote, self.local
        for before, after in (([remote, here], [remote, here]), ([local, here], [remote, here]),
                              ([local, here], [local, remote])):
            self.rejected(before, after)
        require_local_owners(self.tenants, [local, here], [local, here])

    def test_a_missing_ddl_owner_identity_is_rejected(self):
        """ADMIN SHOW DDL's fallback row without an owner manager, history
        store or syncer names no owner, address or node; with a syncer it
        names this node, which no election backs."""
        here, local = self.here, self.local
        empty = ("", "", "", None)
        key, revision, owner = local[3]
        for sample in (empty, ("", "", "", here[3]), (owner, "", owner, local[3]),
                       (owner, local[1], "", local[3]), ("", local[1], "", local[3])):
            self.rejected([sample, here], [sample, here], "no DDL owner identity")
            self.rejected([local, here], [local, sample], "no DDL owner identity")
        for election in (None, ("", revision, owner), (key, 0, owner), (key, revision, "")):
            sample = local[:3] + (election,)
            self.rejected([sample, here], [sample, here], "no DDL owner election winner")
            self.rejected([local, here], [local, sample], "no DDL owner election winner")
        # The fallback row with a syncer names this node at both samples;
        # the election names another.
        fallback = local[:3] + (self.remote[3],)
        self.rejected([fallback, here], [fallback, here], "is %s's, owner %s" % (self.remote_id, owner))

    def test_a_ddl_owner_change_between_samples_is_rejected(self):
        """Owner and self ID both change between the samples (a new owner
        manager, a new owner), each sample local."""
        here, local = self.here, self.local
        new_id = "0b1c2d3e-0000-4000-8000-000000000001"
        other = (new_id, "127.0.0.1:4000", new_id, ("/keyspaces/tidb/1/tidb/ddl/fg/owner/3c6b9a1f0d2e4c11", 905, new_id))
        self.rejected([local, here], [other, here], "keyspace1: the DDL owner changed")
        self.rejected([local, here], [local, other], "keyspace2: the DDL owner changed")
        # The same IDs and election, another address.
        self.rejected([local, here], [(local[0], "127.0.0.1:4001") + local[2:], here], "the DDL owner changed")

    def test_a_self_id_change_is_rejected(self):
        here, local = self.here, self.local
        # Only SELF_ID changes, with the owner and its election unchanged.
        self.rejected([local, here], [(local[0], local[1], here[0], local[3]), here], "the DDL owner changed")
        # SELF_ID changes with the owner and the value of an election key
        # that reads the same: each sample alone is local.
        new_id = "0b1c2d3e-0000-4000-8000-000000000002"
        swapped = (new_id, local[1], new_id, local[3][:2] + (new_id,))
        require_local_owners(self.tenants, [swapped, here], [swapped, here])
        self.rejected([local, here], [swapped, here], "the DDL owner changed")

    def test_a_changed_election_revision_is_rejected(self):
        """The same owner and node at both samples over a lost and re-won
        election: the key comes back at a later create revision (the same
        lease), or under another lease."""
        here, local = self.here, self.local
        key, revision, owner = local[3]
        for election in ((key, revision + 57, owner), (key[:-1] + "9", revision, owner),
                         (key[:-1] + "9", revision + 57, owner)):
            self.rejected([local, here], [local[:3] + (election,), here], "the DDL owner changed")
            self.rejected([local[:3] + (election,), here], [local, here], "the DDL owner changed")

    def test_the_election_winner_is_read_like_the_owner_manager(self):
        self.assertEqual(ddl_owner_election_prefix(1), b"/keyspaces/tidb/1/tidb/ddl/fg/owner")
        self.assertEqual(prefix_range_end(b"/keyspaces/tidb/1/tidb/ddl/fg/owner"),
                         b"/keyspaces/tidb/1/tidb/ddl/fg/ownes")
        self.assertEqual(prefix_range_end(b"a\xff"), b"b")
        self.assertEqual(prefix_range_end(b"\xff"), b"\x00")
        encode = lambda text: base64.b64encode(text.encode()).decode()
        key = "/keyspaces/tidb/1/tidb/ddl/fg/owner/3c6b9a1f0d2e4a02"
        # etcd's JSON gateway: bytes in base64, int64 as strings.
        answer = {"header": {"revision": "930"}, "count": "2",
                  "kvs": [{"key": encode(key), "create_revision": "701", "mod_revision": "702",
                           "version": "2", "value": encode(self.local_id + "_\x01"), "lease": "4353012"}]}
        self.assertEqual(winning_election(answer), (key, 701, self.local_id))
        answer["kvs"][0]["value"] = encode(self.local_id)
        self.assertEqual(winning_election(answer), (key, 701, self.local_id))
        self.assertIsNone(winning_election({"header": {"revision": "930"}}))

    def test_an_accepted_1105_is_rejected(self):
        class SplitError(Exception):
            pass
        def failing(sql):
            raise SplitError(1105, "invalid marker byte, group bytes \"\\x00\"")
        with self.assertRaises(AssertionError):
            run_ddl_until_success(failing, "ALTER TABLE t ATTRIBUTES = 'merge_option=deny'", interval=0)
        calls = []
        def flaky(sql):
            calls.append(sql)
            if len(calls) == 1:
                failing(sql)
        run_ddl_until_success(flaky, "ALTER TABLE t ATTRIBUTES = 'merge_option=deny'", interval=0)
        self.assertEqual(len(calls), 2)

    def test_a_range_mismatch_is_rejected(self):
        group = "keyspace-2-TiDB_DDL_120"
        good = {"rules": [{"id": "table_rule_120_0", "group_id": group, "count": 2,
                           "start_key": table_range(2, 120)[0], "end_key": table_range(2, 120)[1]}]}
        verify_bundle(good, group, 2, table_range(2, 120))
        keyspace_less = {"rules": [dict(good["rules"][0], start_key=encode_bytes(table_prefix(120)).hex(),
                                        end_key=encode_bytes(table_prefix(121)).hex())]}
        other_keyspace = {"rules": [dict(good["rules"][0], start_key=table_range(1, 120)[0],
                                         end_key=table_range(1, 120)[1])]}
        for bundle in (keyspace_less, other_keyspace, {"rules": []}):
            with self.assertRaises(AssertionError):
                verify_bundle(bundle, group, 2, table_range(2, 120))

    def test_the_recorded_vacuous_attributes_run_is_rejected(self):
        """The run that passed before: one DDL owner exercised (keyspace2's),
        a client-visible 1105 on keyspace1's ALTER, and PD's rule with an
        empty range list. Each guard rejects it."""
        owners = {"keyspace2": "127.0.0.1:4000"}
        rules = [{"id": "keyspace/2/schema/s/t", "labels": [{"key": "merge_option", "value": "allow"}],
                  "data": []}]
        with self.assertRaises(AssertionError):
            verify_label_rules(self.tenants, owners, [1, 2], [110, 110], "s", ("deny", "allow"), rules)
        owners["keyspace1"] = "127.0.0.1:4001"
        with self.assertRaises(AssertionError):
            verify_label_rules(self.tenants, owners, [1, 2], [110, 110], "s", ("deny", "allow"), rules)
        def recorded(sql):
            raise RuntimeError(1105, "invalid marker byte, group bytes")
        with self.assertRaises(AssertionError):
            run_ddl_until_success(recorded, "ALTER TABLE t ATTRIBUTES = 'merge_option=deny'", interval=0)
        complete = [
            {"id": "keyspace/%d/schema/s/t" % keyspace_id,
             "labels": [{"key": "merge_option", "value": option}],
             "data": [dict(zip(("start_key", "end_key"), table_range(keyspace_id, 110)))]}
            for keyspace_id, option in ((1, "deny"), (2, "allow"))
        ]
        verify_label_rules(self.tenants, owners, [1, 2], [110, 110], "s", ("deny", "allow"), complete)

    def test_the_encoding_matches_the_keyspace_codec(self):
        # tidb-ddl-label's encode_region_range of keyspace 1's table 100.
        self.assertEqual(encode_bytes(b""), bytes([0] * 8 + [0xF7]))
        # x 000001 t 8000000000000064, memcomparable in groups of eight.
        self.assertEqual(table_range(1, 100), ("7800000174800000ff0000000064000000fc",
                                               "7800000174800000ff0000000065000000fc"))
        self.assertEqual(keyspace_range(1), (encode_bytes(b"x\x00\x00\x01").hex(), encode_bytes(b"x\x00\x00\x02").hex()))


if __name__ == "__main__":
    if "--self-test" in sys.argv:
        sys.argv.remove("--self-test")
        unittest.main(defaultTest="SelfTests", verbosity=2)
    unittest.main(verbosity=2)
