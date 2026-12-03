# 商密后端的运行时加载

TiDB 通过 `security.sm-crypto` 配置启用商密后端。
`fisec-crypto-card` 后端使用 SDF 和厂商 CPC API，要求 Linux/arm64、启用 cgo，
并安装与设备匹配的驱动和 SDK。

## 配置

```toml
[security.sm-crypto]
backend = ""
```

`backend` 支持 `software` 和 `fisec-crypto-card`。

```toml
[security.sm-crypto]
backend = "fisec-crypto-card"

[security.sm-crypto.fisec-crypto-card]
sdf-library-path = "/opt/fisec/lib/libsgd.so"
cpc-library-path = "/opt/fisec/lib/libfmpcie7api.so"
```

两个路径留空时分别使用 `libsgd.so` 和 `libfmpcie7api.so`，由系统动态加载器
查找。路径可指定主库，但它们依赖的库（包括 `libUSBKEYapi.so`）也必须位于
系统加载器的搜索路径中。可通过系统安装配置搜索路径，或在启动进程前指定：

```sh
LD_LIBRARY_PATH=/opt/fisec/lib ./bin/tidb-server --config=/path/to/tidb.toml
```

配置解析、校验和启动均不加载 SDK。第一次使用密码卡时调用 `dlopen`，解析
需要的 SDF/CPC 符号。库或符号缺失时，操作返回错误，TiDB 进程继续运行。
失败会释放该次加载的句柄，可修复环境后重试；成功后保持库加载至进程退出。
更改已加载的库路径、替换库文件或更改后端配置后，应重启 TiDB。

## 轻量检查接口

使用现有状态服务端口：

```sh
curl -i http://127.0.0.1:10080/sm-crypto/check
```

- 关闭时返回 HTTP 200：`{"enabled":false,"status":"disabled"}`，无需 SDK 或硬件。
- `software` 后端不访问硬件，先执行软件 KAT，通过后才返回 HTTP 200：
  `{"enabled":true,"backend":"software","status":"ok"}`；KAT 失败返回 HTTP 503。
- `fisec-crypto-card` 后端加载 SDK、打开 SDF 设备和会话、读取 16 字节随机数，
  再打开并关闭 CPC 设备。成功返回 HTTP 200，例如
  `{"enabled":true,"backend":"fisec-crypto-card","status":"ok","random":"0123456789abcdef0123456789abcdef"}`。
- 密码卡后端缺少库、符号或设备不可用时返回 HTTP 503，JSON 的 `error` 字段包含
  原因。所有已打开的设备和会话都会关闭，重复请求可重试。

该接口验证加载、设备访问和下述固定向量自检，不依赖预置密钥。

## 首次使用已知答案测试

两种后端都必须通过完整的固定 `v1` 已知答案测试（KAT）后才能使用。
测试向量编译进二进制，不从用户配置读取。`software` 后端使用 gmsm 校验
SM2 验签、SM3 摘要和 SM4 加解密；`fisec-crypto-card` 后端校验同样的向量
以及硬件设备访问。

首次调用时串行执行测试，只有包括资源清理在内的完整成功结果才会在进程
生命周期内缓存。加载、设备访问、KAT 或清理失败均会拒绝该后端的使用，后续调用
可以重试。启用硬件时不会自动回退到软件实现；关闭时不会加载 SDK 或打开设备。
启用模式下，`/sm-crypto/check` 也必须在 KAT 通过后才会成功。

## HMAC-SM3 密钥索引

硬件 HMAC-SM3 不再接收主机传入的密钥，而是使用密码卡上指定索引中的密钥。
密钥始终留在卡内，不会导出到主机。

```toml
[security.sm-crypto.fisec-crypto-card]
hmac-sm3-key-index = 6000
```

`hmac-sm3-key-index` 默认是 `6000`，部署时应确认该索引未被设备上的其他业务
占用。第一次使用该索引时：

- `security.sm-crypto.auto-create = true`（默认）：若索引中没有密钥，
  由密码卡生成 32 字节随机密钥并永久保存在该索引。
- `auto-create = false`：索引中没有密钥时返回未初始化错误，需先显式初始化。
- 用户也可以使用厂商工具预先向该索引导入固定密钥；TiDB 只按索引使用，不读取
  密钥内容。

关闭自动创建后，可通过管理接口显式初始化：

```sh
curl -X POST http://127.0.0.1:10080/api/v1/admin/sm-crypto/hardware-key/init
```

成功返回 `{"result":"ok","key-index":6000,"privilege-baselines":[...]}`，
其中 `privilege-baselines` 见下节。索引中已有密钥时接口直接返回成功，
不会覆盖。

测试时建议通过 `TIDB_TEST_SM_CRYPTO_HMAC_KEY_INDEX` 指定一个独立的测试索引，
避免影响生产索引。测试会先向该索引导入固定密钥，再与软件 HMAC-SM3 结果比对。

### 权限完整性基线

启用 SM crypto 后端后，`mysql.user` 等权限表的每一行都带 HMAC-SM3 签名，没有
签名的行在鉴权时被拒绝。**节点启动不会自动为无签名的行补签**：补签等于信任行的
当前内容，篡改授权行再删掉签名行的人本可以借一次重启让伪造的权限生效。

新装集群不需要手工建基线：bootstrap 在写入 root 账号的同一个事务里为这一行签名
（`--secure-bootstrap` 时是 root@localhost），集群启动后即可登录。bootstrap 只签自己
写入的这一行，不会去签表里其他无签名的行。如果 bootstrap 时拿不到密钥（关闭了
`security.sm-crypto.auto-create`，或执行 bootstrap 的节点上没有可用的密码卡），
安装照常完成，root 暂时无签名。

以下场景需要管理员显式初始化一次基线，软件后端用
`POST /api/v1/admin/sm-crypto/keyring/init`，密码卡后端用
`POST /api/v1/admin/sm-crypto/hardware-key/init`：

- bootstrap 时密钥不可用的新装集群；
- 为已有集群开启 SM crypto；
- 升级到引入 `mysql.tidb_privilege_integrity` 的版本；
- 从备份恢复出没有签名的权限行之后。

在此之前所有账号（包括 root）都能认证，但没有任何授权。启动日志会提示：

```text
[WARN] [session.go:...] ["privilege records without an integrity baseline are denied until explicit initialization"] [unsigned=N] [total=M] ...
```

初始化接口只为没有签名的行补签，已有签名不会被替换。返回值的 `privilege-baselines`
和 WARN 日志会列出这次签了哪些记录（如 `mysql.user{host=%, user=root}`），调用后应
逐条确认，避免把来源不明的行一并签入。接口不需要鉴权，状态端口（默认 10080）应只对
运维网络开放。补签在一个事务内完成，行数多时耗时较长（约每行几毫秒），接口对这一步
的超时是 10 分钟。

## 服务器侧 UKey 身份认证

本实现是**服务器侧 UKey 认证**：智能密码钥匙（UKey）插在 TiDB 服务器上，
客户端不需要持有 UKey。客户端仍然使用标准 MySQL 协议，只需要把 UKey 的 PIN
作为密码发送；服务端用 PIN 解锁本机 UKey，让指定密钥槽对服务端生成的随机
挑战签名，再用
账号绑定的公钥在服务端验签。

登录证明采用 **P1 裸签名 + 附加值**：UKey 只返回不含证书的 P1 签名，设备证书
作为附加值随报文一起从 UKey 容器读出并参与校验，不写入数据库；账号里只保存
证书的 SM3 指纹。因此验签的两个阶段——先验外挂证书、再验 P1 签名——针对的是
同一条登录报文。（「P1」习惯上指 PKCS#1 的 RSA 签名；SM2 不是 RSA，这里替换
它的对象是 **SM2WithSM3** 签名算法（GB/T 32918），由 SDF 的
`SDF_InternalSign_ECC`（`cryptographic-card/lib` 里的 `UKeyECCSign`）产出裸
r||s 签名值。）

UKey 认证依赖 SM2，配置位于 `[security.sm-crypto]` 下，并且要求已选择
SM crypto 后端。配置默认关闭，关闭时不加载厂商库、不访问设备：

```toml
[security.sm-crypto]
backend = "fisec-crypto-card"

[security.sm-crypto.ukey-auth]
enabled = false
library-path = ""
```

开启后使用：

```toml
[security.sm-crypto]
backend = "fisec-crypto-card"

[security.sm-crypto.ukey-auth]
enabled = true
library-path = "/usr/lib64/libUSBKEYapi.so"
# 签发设备证书的 SM2 根证书，服务端用它验证 UKey 上的设备证书
sm2-ca-cert = "/etc/tidb/ukey-ca/ca.crt"
```

设备证书用 UKey 专属的 SM2 CA 验证，由 `security.sm-crypto.ukey-auth.sm2-ca-cert`
单独配置，与 `security.ssl-ca` 完全独立：RSA/ECDSA 的 TLS 证书体系不受任何
影响，两者各管各的根证书，互不掺和。`enroll` 传入非 SM2 的 CA 私钥时会直接
报错，不会签出无法验证的证书。

### 认证流程（13 步）

初始化阶段：

1. 在服务器上使用 `tidb-ukey init-ca` 生成 SM2 根 CA：私钥文件 `ca.key` 和自签根证书 `ca.crt`。
2. 在服务器上插入 UKey，管理员使用 PIN 让 UKey 内部生成密钥对，并生成 **PKCS#10 证书请求（CSR）**，请求由 UKey 用内部私钥签名（`tidb-ukey enroll -gen`，外部 CA 场景用 `tidb-ukey csr`）。私钥留在 UKey 内部不可导出，CSR 的自签名同时证明设备持有该私钥。
3. CA 先校验 CSR 自签名，再签发设备证书（外部 CA 场景由 CA 离线签发，服务器用 `tidb-ukey install-cert` 装回）。只有持有 CA 私钥的人才能为 UKey 签出能通过验证的证书。
4. 把设备证书写入 UKey 容器，工具读回比对，并让 UKey 签名验证证书公钥与私钥配对，从而在早期就发现错误。
5. 服务器对设备证书计算 SM3 摘要，与序列号、槽位一起持久化为 `authentication_string`。这是唯一落库的数据。
6. 将 CA 私钥 `ca.key` 从服务器拷走，服务器只保留 `ca.crt`：服务器被入侵也无法签发新的设备证书。

登录阶段：

7. 服务器解析 `authentication_string`，得到序列号、槽位和期望的 SM3 摘要。
8. 服务器生成随机挑战：每次验证的输入都不同，防止重放旧签名。
9. 服务器使用 PIN 打开 UKey，读取设备证书。此时证书只是 P1 报文的**外挂附加值**，尚未被信任。
10. UKey 使用内部私钥对第 8 步的随机挑战签名，返回**裸 P1 签名**（签名值里不含证书）。签名只能由持有对应私钥的这把 UKey 产生。
11. 服务器对第 9 步外挂到报文上的设备证书计算 SM3 摘要，与第 7 步的摘要比对：防止替换设备，伪造序列号的设备、以及其他用户合法 UKey 的证书摘要都对不上，无法冒充登录。
12. 服务器使用 `ca.crt` 验证该外挂证书的签名链和有效期：防止其他 CA（包括伪造、自签）签发的证书以及过期证书。
13. 服务器使用该外挂证书中的公钥验证 P1 签名：防止只有证书副本、没有私钥的仿冒者。

### 登记（生成绑定串）

认证插件名为 `tidb_server_side_ukey_sm2`。`authentication_string` 保存绑定串：

```
ukey1:<serial>:<key-index>:<base64url(SM3(cert))>
```

前缀 `ukey1` 是绑定格式的版本号。根 CA 为密钥槽签发设备证书，证书写入 UKey
容器 `tidb-cert-<key-index>`，绑定串钉住证书指纹。这样即使另一把 UKey
伪造了相同序列号，它没有对应的设备证书，无法通过服务端验签；证书链又保证设备
证书只可能来自本地根 CA。

绑定串由 `tidb-ukey enroll` 生成。根 CA 优先用 `tidb-ukey init-ca` 生成（已
有 SM2 CA 也可复用）。enroll 需要一次 PIN 解锁设备（导出公钥、写入证书
都需要登录），用指定的 SM2 CA 签发设备证书，并做一次签名自检。CA 通过
`-ca-cert <pem>` 和 `-ca-key <pem>` 显式指定两个文件，文件名任意，直接对上
`security.sm-crypto.ukey-auth.sm2-ca-cert` 指向的 CA 证书及其私钥：

```sh
# 第 1 步：生成根 CA（已有 SM2 CA 可跳过；ca.key 生成后应拷走离线保存）
./tidb-ukey init-ca -ca-cert /etc/tidb/ukey-ca/ca.crt -ca-key /etc/tidb/ukey-ca/ca.key

# 第 2~5 步：登记 UKey 并生成绑定串
./tidb-ukey enroll -serial K1426230902B1477 -key-index 0 \
    -ca-cert /etc/tidb/ukey-ca/ca.crt -ca-key /etc/tidb/ukey-ca/ca.key -user alice
# 按提示输入 UKey 用户 PIN
```

输出 `binding` 和可直接执行的 SQL：

```sql
CREATE USER 'alice'@'%' IDENTIFIED WITH 'tidb_server_side_ukey_sm2' AS 'ukey1:K1426230902B1477:0:<base64url>';
```

`-cert-out <path>` 可额外把签发的设备证书以 PEM 形式保存一份，便于审计。
`-csr-out <path>` 可把 UKey 签名的 CSR 另存一份，交给外部 CA 签发。

### 接入外部 CA（PKCS#10）

> **状态：实验性功能。** 目前尚未声明支持接入外部 CA，下面的 PKCS#10 流程仅作
> 说明，后续可能调整。

登记链路按 PKCS#10 拆分，便于把签发交给外部 CA：

```sh
# 1) 服务器上生成 UKey 签名的 CSR（需要 PIN）
./tidb-ukey csr -serial K1426230902B1477 -key-index 0 -csr-out slot0.csr

# 2) CA 侧签名（外部 CA 用自己的接口；这里用本地 sign-csr 演示）
./tidb-ukey sign-csr -csr-in slot0.csr \
    -ca-cert ca.crt -ca-key ca.key -cert-out slot0.pem

# 3) 服务器上校验证书与槽位匹配、能追到 ca.crt，写入 UKey 容器并得到绑定串
./tidb-ukey install-cert -serial K1426230902B1477 -key-index 0 \
    -cert-in slot0.pem -ca-cert ca.crt -user alice
```

CSR 的签名是标准 SM2：按 GB/T 32918 计算 `e = SM3(ZA || CertificationRequestInfo)`，
其中 `ZA` 由签名者公钥和用户 ID 派生，用户 ID 是 SM2 用来区分不同使用者的标识，
未显式指定时取国标默认值 `1234567812345678`。因此外部 CA 可直接用常规 SM2
验签接口校验持有证明；`install-cert` 会核对证书公钥与槽位公钥一致，并校验证书链
能追到必填的 `-ca-cert`，避免装错或装入不受信任的证书。`enroll` 内部同样走 CSR
流程，两种方式产出的绑定串格式完全一致。
`-gen` 会在该槽位重新生成密钥对；已经绑定到该槽位的账号会因此失效，需要重新
登记。不同账号可以绑定同一把 UKey 的不同槽位，也可以共用同一槽位。

### 登录

服务端登录时按绑定串中的序列号打开对应 UKey，用 PIN 解锁，让绑定的密钥槽对
服务端生成的 32 字节随机挑战产生 **P1 裸签名**；同时从 UKey 容器
`tidb-cert-<key-index>` 读回设备证书作为报文的附加值。校验分两个阶段：先验证
外挂证书（指纹与账号一致、证书链能追到 `security.sm-crypto.ukey-auth.sm2-ca-cert`
配置的 SM2 根证书、当前时间在有效期内），再用该证书的公钥验证 P1 签名。证书
不落库。

证书轮换：重新执行 `enroll` 会为同一槽位签发并写入新证书，然后用 SQL 把账号
改绑到新的绑定串（`ALTER USER ... AS '<new binding>'`）。旧绑定串随即失效，
因为容器中已不是旧证书。

客户端需要通过标准 clear-password 插件发送 PIN：

```sh
mysql --enable-cleartext-plugin -h 127.0.0.1 -P 4000 -u alice -p
```

### 部署依赖

UKey 按标准 USB Mass Storage 枚举，不需要厂商内核驱动；Linux 使用内核
`usb-storage`/`uas` 和 SCSI generic 设备 `/dev/sgN`。需要保证运行 TiDB 的
用户对对应 `/dev/sgN` 有读写权限（真机上通常是 `root:cdrom 660`，非 root
部署需要增加 udev 规则或调整运行用户所属组）。
