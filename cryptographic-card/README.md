# 商密后端的运行时加载

TiDB 通过 `security.sm-crypto` 配置启用商密后端。
`fisec-crypto-card` 后端使用 SDF 和厂商 CPC API，要求 Linux/arm64、启用 cgo，
并安装与设备匹配的驱动和 SDK。

## 配置

默认关闭，不加载厂商动态库，也不访问设备。可以省略整个配置节，或仅设置
`enabled = false`，无需设置 `backend` 或库路径：

```toml
[security.sm-crypto]
enabled = false
```

开启密码卡时，必须指定 `backend`：

```toml
[security.sm-crypto]
enabled = true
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
- 开启时加载 SDK、打开 SDF 设备和会话、读取 16 字节随机数，再打开并关闭
  CPC 设备。成功返回 HTTP 200，例如
  `{"enabled":true,"status":"ok","random":"0123456789abcdef0123456789abcdef"}`。
- 开启后缺少库、符号或设备不可用时返回 HTTP 503，JSON 的 `error` 字段包含原因。
  所有已打开的设备和会话都会关闭，重复请求可重试。

该接口验证加载和设备访问，不依赖预置密钥或自检向量。
