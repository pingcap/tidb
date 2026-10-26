#!/usr/bin/env python3
# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Real loopback/mocktikv policy checks with installed Connector/C and fixed JDBC.
No downloads, external accounts, or modification of the supplied installations.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shlex
import socket
import subprocess
import tempfile
import time

PASSWORD = "Public-Policy-Fixture8!"
SUITES = {
    "ECC_SM4_GCM_SM3": "ECC-SM2-SM4-GCM-SM3",
    "ECC_SM4_CBC_SM3": "ECC-SM2-SM4-CBC-SM3",
    "ECDHE_SM4_GCM_SM3": "ECDHE-SM2-SM4-GCM-SM3",
    "ECDHE_SM4_CBC_SM3": "ECDHE-SM2-SM4-CBC-SM3",
}


def run(command, env=None, timeout=60):
    result = subprocess.run([str(x) for x in command], env=env, capture_output=True,
                            text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{Path(command[0]).name} failed ({result.returncode})")
    return result.stdout.strip()


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def certificates(openssl, directory, env):
    directory.mkdir()
    for name in ("server-ca", "client-ca", "untrusted-ca"):
        run([openssl, "genpkey", "-algorithm", "SM2", "-out", directory / f"{name}.key"], env)
        run([openssl, "req", "-new", "-x509", "-sm3", "-key", directory / f"{name}.key",
             "-out", directory / f"{name}.pem", "-days", "2", "-subj", f"/CN={name}",
             "-addext", "basicConstraints=critical,CA:TRUE",
             "-addext", "keyUsage=critical,keyCertSign,cRLSign"], env)
    identities = ("server", "client", "untrusted", "expired", "wrong-eku",
                  "wrong-ku", "wrong-subject", "wrong-san", "wrong-issuer")
    for index, identity in enumerate(identities):
        for role in ("sign", "enc"):
            name = f"{identity}-{role}"
            issuer = "server-ca" if identity in ("server", "wrong-issuer") else "client-ca"
            if identity == "untrusted":
                issuer = "untrusted-ca"
            cn = "localhost" if identity == "server" else "client"
            if identity == "wrong-subject":
                cn = "other"
            usage = "digitalSignature" if role == "sign" else "keyAgreement,keyEncipherment,dataEncipherment"
            if identity == "wrong-ku":
                usage = "keyEncipherment" if role == "sign" else "digitalSignature"
            eku = "serverAuth" if identity in ("server", "wrong-eku") else "clientAuth"
            san = "DNS:client,IP:127.0.0.1,URI:spiffe://test/client"
            if identity == "server":
                san = "DNS:localhost,IP:127.0.0.1"
            if identity == "wrong-san":
                san = "DNS:other,IP:127.0.0.2,URI:spiffe://test/other"
            extension = directory / f"{name}.ext"
            extension.write_text("basicConstraints=critical,CA:FALSE\n"
                                 f"keyUsage=critical,{usage}\nextendedKeyUsage={eku}\n"
                                 f"subjectAltName={san}\n")
            run([openssl, "genpkey", "-algorithm", "SM2", "-out", directory / f"{name}.key"], env)
            run([openssl, "req", "-new", "-sm3", "-key", directory / f"{name}.key",
                 "-out", directory / f"{name}.csr", "-subj", f"/CN={cn}"], env)
            validity = ["-not_before", "20200101000000Z", "-not_after", "20200102000000Z"] if identity == "expired" else ["-days", "1"]
            run([openssl, "x509", "-req", "-sm3", "-in", directory / f"{name}.csr",
                 "-CA", directory / f"{issuer}.pem", "-CAkey", directory / f"{issuer}.key",
                 "-set_serial", str(index * 2 + (1 if role == "sign" else 2)),
                 *validity, "-extfile", extension,
                 "-out", directory / f"{name}.pem"], env)
    (directory / "bundle.pem").write_bytes((directory / "server-ca.pem").read_bytes()
                                         + (directory / "client-ca.pem").read_bytes())
    run([openssl, "req", "-new", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-keyout", directory / "tls.key", "-out", directory / "tls.pem", "-subj", "/CN=localhost",
         "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"], env)
    for key in directory.glob("*.key"):
        key.chmod(0o600)


@contextlib.contextmanager
def server(binary, directory, certs, auth, suites, evidence):
    directory.mkdir()
    sql_port, status_port = port(), port()
    while status_port == sql_port:
        status_port = port()
    security = {
        "auto-tls": False, "ssl-cert": str(certs / "tls.pem"), "ssl-key": str(certs / "tls.key"),
        "tlcp-ca": str(certs / "bundle.pem"), "tlcp-sig-cert": str(certs / "server-sign.pem"),
        "tlcp-sig-key": str(certs / "server-sign.key"), "tlcp-enc-cert": str(certs / "server-enc.pem"),
        "tlcp-enc-key": str(certs / "server-enc.key"), "tlcp-client-auth": auth,
        "tlcp-cipher-suites": suites,
    }
    config = directory / "tidb.toml"
    config.write_text('enable-telemetry = false\n[log]\nlevel = "debug"\n[security]\n'
                      + "".join(f"{key} = {json.dumps(value)}\n" for key, value in security.items()))
    env = os.environ.copy()
    env.update(GOMAXPROCS="4", GOMEMLIMIT="2GiB")
    with (directory / "stdout.log").open("w") as output:
        process = subprocess.Popen([str(binary), "--store=mocktikv", "--host=127.0.0.1",
                                    f"-P={sql_port}", "--status-host=127.0.0.1", f"--status={status_port}",
                                    f"--path={directory / 'data'}", f"--temp-dir={directory / 'temp'}",
                                    f"--socket={directory / 'tidb.sock'}", f"--config={config}",
                                    f"--log-file={directory / 'server.log'}",
                                    f"--log-slow-query={directory / 'slow.log'}"],
                                   env=env, stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("mocktikv server exited before readiness")
                try:
                    with socket.create_connection(("127.0.0.1", sql_port), timeout=1) as connection:
                        if connection.recv(4):
                            break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError("mocktikv readiness timed out")
            yield sql_port
        finally:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
            log = directory / "server.log"
            if log.exists():
                evidence.extend(line for line in log.read_text().splitlines()
                                if "TLCP handshake completed" in line or "client tlcp verification enabled" in line)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--tidb-server", type=Path, required=True)
    parser.add_argument("--connector-config", type=Path, required=True)
    parser.add_argument("--tongsuo-prefix", type=Path, required=True)
    parser.add_argument("--java-reference", type=Path, required=True)
    parser.add_argument("--java-driver", type=Path, required=True,
                        help="Complete driver rebuilt from the pinned reference source; the bundled JAR has stale capability bits")
    parser.add_argument("--java-home", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    if args.report.exists():
        parser.error("report must be a new file")
    binary = args.tidb_server.resolve(strict=True)
    config = args.connector_config.resolve(strict=True)
    openssl = args.tongsuo_prefix.resolve(strict=True) / "bin/openssl"
    reference = args.java_reference.resolve(strict=True)
    bundled = reference / "mysql-connector-java-8.0.29-tidb-1.0.0.jar"
    if digest(bundled) != "cdcc624f37471880808488391e511989ad7a6321eac940f20ecbf0460dbe4736":
        parser.error("requires the pinned JDBC reference artifact")
    java_commit = run(["git", "-C", reference, "rev-parse", "HEAD"])
    if java_commit != "1ac4a47e076b8498d388b1bb500821e4cf52a1eb":
        parser.error("requires the pinned JDBC reference source")
    jar = args.java_driver.resolve(strict=True)
    jars = [jar, *(reference / "lib" / name for name in
                   ("bcprov-jdk15on-1.70.jar", "kona-crypto-1.0.9.jar", "kona-pkix-1.0.9.jar",
                    "kona-ssl-1.0.9.jar", "kona-provider-1.0.9.jar"))]
    env = os.environ.copy()
    env.pop("LD_LIBRARY_PATH", None)
    for name in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS"):
        env.pop(name, None)
    env.update(OPENSSL_CONF="/dev/null", OPENSSL_MODULES=str(args.tongsuo_prefix / "lib/ossl-modules"))
    report = {"completed": False, "scope": "real loopback TiDB/mocktikv TLCP policy",
              "tidb_sha256": digest(binary), "tidb_version": run([binary, "-V"]),
              "tongsuo_version": run([openssl, "version", "-a"], env),
              "crypto_artifacts": {p.name: digest(p) for p in (openssl, args.tongsuo_prefix / "lib/libssl.so.3", args.tongsuo_prefix / "lib/libcrypto.so.3")},
              "java_source_commit": java_commit, "bundled_java_jar_sha256": digest(bundled),
              "java_version": run([args.java_home / "bin/java", "--version"], env),
              "test_sources": {p.name: digest(p) for p in Path(__file__).resolve().parent.iterdir() if p.suffix in (".py", ".c", ".java")},
              "java_artifacts": {p.name: digest(p) for p in jars}, "tests": [], "handshakes": [],
              "remaining": ["Pinned JDBC TLCP implementation has no client KeyManager; Java mTLS positive acceptance remains open."]}
    def check(name, result, expected, errno=None):
        passed = bool(result["connected"]) == expected
        if expected:
            passed = passed and bool(result["ok"])
        if errno is not None:
            passed = passed and result.get("errno") == errno
            if errno in (2026, 1045):
                passed = passed and result.get("state") == ("HY000" if errno == 2026 else "28000")
        report["tests"].append({"name": name, "passed": passed, "result": result})
        print(name, "PASS" if passed else "FAIL", flush=True)
        if not passed:
            raise AssertionError(name)
    try:
        with tempfile.TemporaryDirectory(prefix="pkdb-tlcp-policy-") as temporary:
            work = Path(temporary)
            certs = work / "certs"
            certificates(openssl, certs, env)
            source = Path(__file__).resolve().parent
            cflags = shlex.split(run([config, "--cflags"]))
            libs = shlex.split(run([config, "--libs"]))
            libdir = Path(run([config, "--variable=pkglibdir"]))
            plugins = run([config, "--plugindir"])
            client = work / "client"
            run(["cc", "-Wall", "-Wextra", "-Werror", *cflags, source / "client.c", *libs, f"-Wl,-rpath,{libdir}",
                 f"-Wl,-rpath,{args.tongsuo_prefix / 'lib'}", "-o", client], env)
            report["c_libraries"] = run(["ldd", client], env)
            if f"libssl.so.3 => {args.tongsuo_prefix / 'lib/libssl.so.3'} " not in report["c_libraries"]:
                raise RuntimeError("C client loaded a different crypto library")
            report["connector_sha256"] = digest(libdir / "libmariadb.so.3")
            classpath = os.pathsep.join(str(p) for p in jars)
            run([args.java_home / "bin/javac", "-cp", classpath, "-d", work, source / "TLCPPolicyClient.java"], env)
            java = [args.java_home / "bin/java", "-cp", str(work) + os.pathsep + classpath, "TLCPPolicyClient"]
            trust = work / "trust.jks"
            bad_trust = work / "bad-trust.jks"
            run([*java, "store", certs / "server-ca.pem", trust], env)
            run([*java, "store", certs / "untrusted-ca.pem", bad_trust], env)

            def c(port_value, suite, user="root", identity="client", password="", mode="tlcp", sql="-", mismatch=None):
                pair = [certs / f"{identity}-sign.pem", certs / f"{identity}-sign.key",
                        certs / f"{identity}-enc.pem", certs / f"{identity}-enc.key"]
                if identity is None:
                    pair = ["-"] * 4
                if mismatch == "sign":
                    pair[1] = certs / "client-enc.key"
                if mismatch == "enc":
                    pair[3] = certs / "client-sign.key"
                client_env = env.copy()
                client_env["TLCP_TEST_PASSWORD"] = password
                ca_file = certs / ("tls.pem" if mode == "tls" else "server-ca.pem")
                result = json.loads(run([client, port_value, ca_file, suite, *pair, user, mode, sql, plugins], client_env))
                if result["connected"] and bool(result["encrypted"]) != (mode != "plain"):
                    raise AssertionError("C client transport does not match the requested mode")
                if result["connected"] and mode == "tlcp":
                    if result["protocol_id"] != 0x101 or result["verified"] != 1 or result["cipher"] != suite:
                        raise AssertionError("C negotiated transport does not match its required policy")
                return result

            def jdbc(port_value, user="root", password="", trusted=True):
                client_env = env.copy()
                client_env["TLCP_TEST_PASSWORD"] = password
                return json.loads(run([*java, "connect", port_value, user, trust if trusted else bad_trust], client_env))

            setup = work / "setup.sql"
            requirements = {"none": "NONE", "ssl": "SSL", "x509": "X509", "subject": "SUBJECT '/CN=client'",
                            "issuer": "ISSUER '/CN=client-ca'", "san": "SAN 'DNS:client,IP:127.0.0.1,URI:spiffe://test/client'",
                            "cipher": "CIPHER 'ECC_SM4_GCM_SM3'"}
            setup.write_text("".join(f"CREATE USER 'policy_{name}'@'%' IDENTIFIED WITH mysql_native_password BY '{PASSWORD}' REQUIRE {requirement};\n"
                                     for name, requirement in requirements.items()))
            all_suites = list(SUITES)
            with server(binary, work / "strict", certs, "require-and-verify", all_suites, report["handshakes"]) as sql_port:
                check("setup", c(sql_port, SUITES[all_suites[0]], sql=setup), True)
                for suite in all_suites:
                    check("c-valid-" + suite, c(sql_port, SUITES[suite]), True)
                    check("c-missing-" + suite, c(sql_port, SUITES[suite], identity=None), False, 2026)
                for identity in ("untrusted", "expired", "wrong-eku", "wrong-ku"):
                    check("c-invalid-sign-" + identity, c(sql_port, SUITES[all_suites[0]], identity=identity), False, 2026)
                    check("c-invalid-ecdhe-" + identity, c(sql_port, SUITES[all_suites[2]], identity=identity), False, 2026)
                for role in ("sign", "enc"):
                    check("c-mismatched-key-" + role, c(sql_port, SUITES[all_suites[2]], mismatch=role), False, 2026)
                for name in requirements:
                    check("c-require-" + name, c(sql_port, SUITES[all_suites[0]], user="policy_" + name, password=PASSWORD), True)
                for name, identity in (("subject", "wrong-subject"), ("issuer", "wrong-issuer"), ("san", "wrong-san")):
                    check("c-reject-" + name, c(sql_port, SUITES[all_suites[0]], user="policy_" + name, password=PASSWORD, identity=identity), False, 1045)
                check("c-reject-account-cipher", c(sql_port, SUITES[all_suites[1]], user="policy_cipher", password=PASSWORD), False, 1045)
                check("c-wrong-password-with-valid-certificate", c(sql_port, SUITES[all_suites[0]], user="policy_x509", password="wrong"), False, 1045)
                check("c-tls-require-ssl-regression", c(sql_port, "-", user="policy_ssl", password=PASSWORD, mode="tls"), True)
                check("c-plaintext-require-ssl", c(sql_port, "-", user="policy_ssl", password=PASSWORD, mode="plain"), False, 1045)
                check("java-missing-client-certificate", jdbc(sql_port, "policy_none", PASSWORD), False, 0)

            with server(binary, work / "allowlist", certs, "require-and-verify", [all_suites[0]], report["handshakes"]) as sql_port:
                check("c-allowlist-intersection", c(sql_port, SUITES[all_suites[0]]), True)
                check("c-no-intersection-no-fallback", c(sql_port, SUITES[all_suites[1]]), False, 2026)

            for policy in ("none", "verify-if-given"):
                with server(binary, work / policy, certs, policy, [all_suites[0]], report["handshakes"]) as sql_port:
                    check("setup-" + policy, c(sql_port, SUITES[all_suites[0]], sql=setup), True)
                    check("c-" + policy + "-without-certificate", c(sql_port, SUITES[all_suites[0]], identity=None), True)
                    check("java-" + policy + "-without-certificate", jdbc(sql_port, "policy_none", PASSWORD), True)
                    check("java-" + policy + "-require-ssl", jdbc(sql_port, "policy_ssl", PASSWORD), True)
                    check("java-" + policy + "-require-x509", jdbc(sql_port, "policy_x509", PASSWORD), False, 1045)
                    check("java-" + policy + "-untrusted-server", jdbc(sql_port, "policy_none", PASSWORD, trusted=False), False, 0)
            if not any("verified subject" in entry for entry in report["handshakes"]):
                raise AssertionError("server did not record a verified peer identity")
            for case in report["tests"]:
                if case["name"].startswith("java-") and case["result"]["connected"]:
                    marker = f'[conn={case["result"]["connection_id"]}]'
                    if not any(marker in entry and "[version=257]" in entry and "[cipher=ECC_SM4_GCM_SM3]" in entry for entry in report["handshakes"]):
                        raise AssertionError("JDBC connection has no matching TLCP handshake evidence")
            report["completed"] = True
    finally:
        args.report.write_text(json.dumps(report, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
