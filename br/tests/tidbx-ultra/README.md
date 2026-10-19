<<<<<<< HEAD
# tidbx-ultra BR/Lightning CI Runner

这个目录用于在 tidbx-ultra playground 集群上复用现有 BR/Lightning 集成测试：

- BR case 来自 `br/tests/<case>/run.sh`
- Lightning case 来自 `lightning/tests/<case>/run.sh`
- 当前确认可稳定通过的 case 记录在 `supported_cases.tsv`
- 当前未纳入 CI baseline 的 case 和原因记录在 `unsupported_cases.md`

未纳入 `supported_cases.tsv` 不等于永久不支持。新增或恢复 case 前，应先在
tidbx-ultra playground 上复测稳定，再加入 baseline，并同步更新 `unsupported_cases.md`。

## CI 执行方式

`run_group.sh` 单次只串行执行选中的 case。CI 层负责用不同 `--group` 并行启动多个任务，
类似现有 BR/Lightning integration CI。

BR 推荐按 4 组并行：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

Lightning 推荐按 8 组并行：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --group G0
```

## 必需输入

CI 应显式传入各 binary 路径：

```bash
PLAYGROUND_BINPATH=/path/to/playground \
DB_BINPATH=/path/to/tidbx-server \
TIKV_WORKER_BINPATH=/path/to/tikv-worker \
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

这些变量的用途：

- `PLAYGROUND_BINPATH`：tidbx-ultra playground binary
- `DB_BINPATH`：传给 playground 的 `--db.binpath`
- `TIKV_WORKER_BINPATH`：传给 playground 的 `--tikv.worker.binpath`
- `PD_CTL_BINPATH`：可选；未设置时 runner 会先从 `PATH` 查找 `pd-ctl`，再尝试使用
  `PACKAGE_DIR` 下的 `pd-ctl*.tar.gz`

playground 启动命令不传 `--pd.binpath`，PD 由当前 playground/package 环境解析。

本地手动执行时也可以只设置 `PACKAGE_DIR`：

```bash
PACKAGE_DIR=/path/to/package \
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

此时 `PACKAGE_DIR` 至少需要包含：

- `playground`
- `tidbx-server`
- `tikv-worker`

## 常用命令

查看分组：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --list-groups
./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --list-groups
```

只打印将要执行的 case：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0 --dry-run
```

运行单个或多个已支持 case：

```bash
./br/tests/tidbx-ultra/run_group.sh \
  --case br:br_backup_empty \
  --case lightning:lightning_bom_file
```

默认结果和日志目录是 `/tmp/tidbx_ultra_br_lightning_ci`。可以通过
`TIDBX_ULTRA_TEST_ROOT=/path/to/workdir` 覆盖。

## 维护原则

- runner 会设置 `TIDBX_ULTRA=1`。如果原 case 必须为 ultra 做适配，应只在
  `TIDBX_ULTRA=1` 分支里改变行为，避免影响原 BR/Lightning 测试语义。
- 不要把只偶尔通过或尚未定位原因的 case 加入 `supported_cases.tsv`。
- 如果失败原因是 playground 拓扑缺失、测试脚本假设不适配或功能兼容性问题，应记录到
  `unsupported_cases.md`，后续修复并复测稳定后再移入 baseline。
||||||| 642f201ad6
=======
# tidbx-ultra BR/Lightning/Dumpling CI Runner

这个目录用于在 tidbx-ultra playground 集群上复用现有 BR/Lightning/Dumpling 集成测试：

- BR case 来自 `br/tests/<case>/run.sh`
- Lightning case 来自 `lightning/tests/<case>/run.sh`
- Dumpling case 来自 `dumpling/tests/<case>/run.sh`
- 当前确认可稳定通过的 case 记录在 `supported_cases.tsv`
- 当前 Dumpling baseline 单独记录在 `dumpling_supported_cases.tsv`
- 当前未纳入 CI baseline 的 case 和原因记录在 `unsupported_cases.md`

未纳入 `supported_cases.tsv` 不等于永久不支持。新增或恢复 case 前，应先在
tidbx-ultra playground 上复测稳定，再加入 baseline，并同步更新 `unsupported_cases.md`。

## CI 执行方式

`run_group.sh` 单次只串行执行选中的 case。CI 层负责用不同 `--group` 并行启动多个任务，
类似现有 BR/Lightning integration CI。

BR 推荐按 4 组并行：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

Lightning 推荐按 8 组并行：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --group G0
```

Dumpling 推荐按 4 组并行，并且必须显式选择 `--suite dumpling`。默认 `--suite all`
只覆盖 BR/Lightning，避免改变已有 CI 的执行面：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite dumpling --groups 4 --group G0
```

## 必需输入

CI 应显式传入各 binary 路径：

```bash
PLAYGROUND_BINPATH=/path/to/playground \
DB_BINPATH=/path/to/tidbx-server \
TIKV_WORKER_BINPATH=/path/to/tikv-worker \
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

这些变量的用途：

- `PLAYGROUND_BINPATH`：tidbx-ultra playground binary
- `DB_BINPATH`：传给 playground 的 `--db.binpath`
- `TIKV_WORKER_BINPATH`：传给 playground 的 `--tikv.worker.binpath`
- `PD_CTL_BINPATH`：可选；未设置时 runner 会先从 `PATH` 查找 `pd-ctl`，再尝试使用
  `PACKAGE_DIR` 下的 `pd-ctl*.tar.gz`

playground 启动命令不传 `--pd.binpath`，PD 由当前 playground/package 环境解析。

本地手动执行时也可以只设置 `PACKAGE_DIR`：

```bash
PACKAGE_DIR=/path/to/package \
  ./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0
```

此时 `PACKAGE_DIR` 至少需要包含：

- `playground`
- `tidbx-server`
- `tikv-worker`

Dumpling suite 还需要当前 repo 的 `bin/dumpling`、`bin/tidb-lightning` 和
`bin/sync_diff_inspector`。CI pipeline 应在运行前构建或准备这些工具。

## 常用命令

查看分组：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --list-groups
./br/tests/tidbx-ultra/run_group.sh --suite lightning --groups 8 --list-groups
./br/tests/tidbx-ultra/run_group.sh --suite dumpling --groups 4 --list-groups
```

只打印将要执行的 case：

```bash
./br/tests/tidbx-ultra/run_group.sh --suite br --groups 4 --group G0 --dry-run
```

运行单个或多个已支持 case：

```bash
./br/tests/tidbx-ultra/run_group.sh \
  --case br:br_backup_empty \
  --case lightning:lightning_bom_file
```

运行单个 Dumpling case：

```bash
./br/tests/tidbx-ultra/run_group.sh --case dumpling:empty_database
```

默认结果和日志目录是 `/tmp/tidbx_ultra_br_lightning_ci`。可以通过
`TIDBX_ULTRA_TEST_ROOT=/path/to/workdir` 覆盖。

## 维护原则

- runner 会设置 `TIDBX_ULTRA=1`。如果原 case 必须为 ultra 做适配，应只在
  `TIDBX_ULTRA=1` 分支里改变行为，避免影响原 BR/Lightning 测试语义。
- Dumpling runner 不调用 `dumpling/tests/run.sh`，而是直接运行单个
  `dumpling/tests/<case>/run.sh`。它会为每个 case 启动 source 和 target 两个
  tidbx-ultra playground，并用 wrapper 把原 Dumpling case 里的 3306/4000 端口语义
  分别映射到 source/target。
- 不要把只偶尔通过或尚未定位原因的 case 加入 `supported_cases.tsv`。
- 如果失败原因是 playground 拓扑缺失、测试脚本假设不适配或功能兼容性问题，应记录到
  `unsupported_cases.md`，后续修复并复测稳定后再移入 baseline。
>>>>>>> aa4666ba407cb6a8d539771580127f75711bd670
