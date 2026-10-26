# TLCP client certificate and account policy

This server change tracks [Connector/C #23](https://git.pingcap.net/pingkai/pingkaidb-connector-c/issues/23).
The complete cross-language acceptance remains open until the Java client can
supply client certificates and configure its TLCP suite policy.

## Server configuration

Configure both server certificate/key pairs before enabling a TLCP policy:

```toml
[security]
tlcp-sig-cert = "/path/server-sign.pem"
tlcp-sig-key = "/path/server-sign.key"
tlcp-enc-cert = "/path/server-enc.pem"
tlcp-enc-key = "/path/server-enc.key"
tlcp-ca = "/path/client-ca-bundle.pem"
tlcp-client-auth = "require-and-verify"
tlcp-cipher-suites = ["ECC_SM4_GCM_SM3", "ECDHE_SM4_GCM_SM3"]
```

These are startup options. Client authentication modes:

| Value | Behavior |
| --- | --- |
| empty or `none` | Preserve one-way authentication. Loading a CA alone does not enable client verification. |
| `verify-if-given` | Verify a presented client certificate; an ECC client may omit it. |
| `require-and-verify` | Require a trusted, current client certificate. |

Both verifying modes require an explicit CA bundle. The entire PEM bundle is
loaded, including CAs after the first entry. Incomplete server key pairs, invalid
authentication modes, unavailable/unparseable CA material, and unknown/duplicate
suite names fail startup. There is no silently disabled TLCP listener.

TLCP is restricted to version 1.1 (`0x0101`). An empty suite list permits these
four suites; a configured list restricts negotiation to its members:

| Server / REQUIRE CIPHER name | Tongsuo name | Wire ID |
| --- | --- | --- |
| `ECC_SM4_CBC_SM3` | `ECC-SM2-SM4-CBC-SM3` | `0xe013` |
| `ECC_SM4_GCM_SM3` | `ECC-SM2-SM4-GCM-SM3` | `0xe053` |
| `ECDHE_SM4_CBC_SM3` | `ECDHE-SM2-SM4-CBC-SM3` | `0xe011` |
| `ECDHE_SM4_GCM_SM3` | `ECDHE-SM2-SM4-GCM-SM3` | `0xe051` |

The provider determines preference among allowed suites. No intersection fails
the handshake. A failed TLCP handshake cannot become TLS or plaintext on the same
connection. TLS and plaintext connections remain separately governed by existing
TLS configuration, `require_secure_transport`, and account requirements.

In verifying modes, signing leaves must permit DigitalSignature and validate
for clientAuth. ECDHE additionally requires a trusted encryption leaf permitting
KeyAgreement and clientAuth. The extra verification narrows the provider's
clientAuth-or-serverAuth purpose check. Normal X.509 rules still apply: an absent
EKU extension is unrestricted, while an exclusive serverAuth EKU is rejected.
ECC authentication proves possession of the signing key; it does not prove
possession of an unused client encryption key. The ECDHE tests separately
exercise encryption-key possession.

Server session resumption stays disabled: this gotlcp version does not restore
VerifiedChains during resumption. Every accepted verifying connection therefore
checks the current certificate validity and trust policy. Debug logs after a
completed handshake record actual protocol ID, cipher, resumption status and,
when verified, peer subject/issuer. Startup logs report the configured
verification/mandatory-certificate policy, rather than the mere presence of a CA.

## Account authorization

TLS and TLCP use the same existing REQUIRE matcher through a private certificate
identity view. Only verified chain leaves populate that view; raw PeerCertificates
never grant X509 identity. Ordinary TLS name formatting, SAN matching, and
multi-chain behavior are preserved.

TLCP now satisfies REQUIRE SSL, and a verified signing identity participates in
REQUIRE X509, SUBJECT, ISSUER, SAN (DNS/IP/URI), and CIPHER. TLCP cipher names are
accepted by CREATE/ALTER USER through the existing supported-cipher registry.
As with the existing TLS matcher, specified requirements, including cipher-only
requirements, also require a verified certificate. Certificate authentication
does not bypass the database password or authentication plugin.

## Verification

Targeted Go tests cover configuration validation, real provider handshakes
across all four suites, each signing certificate rejection, ECDHE encryption
certificate rejection, deliberate signing/encryption private-key mismatch,
optional verification, CA bundles, server key-pair mismatch, and repeated session
offers with certificate expiry. Account tests cover unverified peers, SSL/X509,
subject/issuer/DNS/IP/URI/cipher mismatches, and correct/incorrect passwords.
The existing `TestCheckCertBasedAuth` remains the TLS regression test.

```sh
make failpoint-enable
GOMAXPROCS=6 go test -p 4 -tags=intest,deadlock ./pkg/config ./pkg/util ./pkg/privilege/privileges \
  -run '^(TestTLCPPolicy|TestTLCPClientCertificatePolicy|TestTLCPAccountRequirements|TestCheckCertBasedAuth|TestConfig|TestLoadConfig|TestValidation|TestSecurity)' -count=1
make failpoint-disable
make fmt
make check
make server
```

Run failpoint toggling sequentially with compilation and checks. The real
loopback runner requires a prebuilt server, an isolated installed Connector/C
with TLCP enabled, Tongsuo 8.5.0, and the fixed Java source/dependencies:

```sh
python3 tests/pkdb_tlcp_policy/run.py \
  --tidb-server /path/tidb-server \
  --connector-config /path/connector-install/bin/mariadb_config \
  --tongsuo-prefix /path/tongsuo-install \
  --java-reference /path/mysql-connector-j \
  --java-driver /path/rebuilt-complete-driver.jar \
  --java-home /path/jdk17 \
  --report /path/new-report.json
```

The runner compiles independent C/JDBC consumers, generates short-lived SM2
fixtures, starts disposable mocktikv instances on loopback, verifies actual C
library resolution, and records binary/library/source hashes and restricted
diagnostics. It cleans up its processes and private keys. Successful JDBC
connections are matched by CONNECTION_ID to completed server TLCP handshake
logs. Local execution passed 48/48 checks, including C reset/change_user,
strict-client-certificate rejection, all account requirements, password
rejection, suite intersection/no intersection, ordinary TLS regression, and
Java one-way/optional-verification connections.

This is Linux x86_64/mocktikv evidence. Production TiKV, proxies, other platforms,
certificate revocation policy, performance and long-running behavior were not
validated here. Strict mode adds a second chain verification to narrow EKU
semantics; its performance cost has not been benchmarked.

## Java reference and remaining acceptance

The fixed Java source is `1ac4a47e076b8498d388b1bb500821e4cf52a1eb` from
`pingkai/mysql-connector-j`. Its bundled JAR
(`cdcc624f37471880808488391e511989ad7a6321eac940f20ecbf0460dbe4736`)
uses the older bit-25 capability; the current source uses bit 29. A bundled-JAR
authentication failure is not evidence of a mandatory-client-certificate check.

The complete unmodified source was rebuilt with its Ant compile target, JDK
8u202 compiler, and bundled dependencies, and executed with JDK 17.0.19. For
example, with Ant and its launcher on the classpath:

```sh
java -cp /path/ant.jar:/path/ant-launcher.jar org.apache.tools.ant.Main \
  -Dcom.mysql.cj.build.jdk=/path/jdk8 -Dcom.mysql.cj.extra.libs=lib compile
jar cf /path/rebuilt-complete-driver.jar -C build/mysql-connector-java-8.0.29-tidb-1.0.0 .
```

No selective class substitution or Java source patch was used. Java dependencies
are external test inputs and are not bundled with TiDB.

The rebuilt driver completes real TLCP 1.1/GCM connections for explicit
mysql_native_password test accounts under `none` and `verify-if-given`;
REQUIRE SSL succeeds, REQUIRE X509 without a certificate returns 1045/28000,
and an untrusted server CA is rejected. Mandatory client certificates reject
this driver before database authentication. It still initializes the TLCP
SSLContext without client KeyManagers and hardcodes all four suites. Java mTLS
success, client suite restrictions, and the bundled artifact/source mismatch
remain follow-up work under Connector/C #9/#23. The source-built driver's
empty-password bootstrap root login also returned 1045; that observation is
outside the explicit-password acceptance matrix and is not counted as a pass.

Do not close #23, its parent security tasks, or the full roadmap on the strength
of the 48 passing checks. The unmerged TiDB change_user fix #1387 is not included
in this server branch.
