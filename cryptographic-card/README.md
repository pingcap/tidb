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

成功返回 `{"result":"ok","key-index":6000}`。索引中已有密钥时接口直接返回成功，
不会覆盖。

测试时建议通过 `TIDB_TEST_SM_CRYPTO_HMAC_KEY_INDEX` 指定一个独立的测试索引，
避免影响生产索引。测试会先向该索引导入固定密钥，再与软件 HMAC-SM3 结果比对。
