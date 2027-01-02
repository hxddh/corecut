# Corecut 规格 v1.1

> 状态：待实现（取代 v1.0）
> 日期：2026-12-02
> 本版对 v1.0 的修订依据均来自实地核查（见 §0.2），凡标注「实现时核实」的条目，实现者须在编码前以上游源码为准并在 PR 中记录结论。

---

## 0. 修订说明

### 0.1 相对 v1.0 的主要变更

| # | v1.0 原文 | v1.1 修订 | 原因 |
|---|---|---|---|
| 1 | GUI 依赖 `nsh`（最新版） | 依赖 Native Shell 的 `nsh-*` crate 家族（当前 0.8.x），版本约束 `"0.8"` + 提交 `Cargo.lock` + 每日 Canary | crates.io 上 `nsh` 是 nuta/nsh 命令行 shell，与 UI 框架无关；0.x 次版本升级属破坏性变更 |
| 2 | `.corecut` 免解压「直接挂载」进 DuckDB | 进程内解码 Parquet → Arrow → `Appender::append_record_batch` 装入私有内存 DuckDB；超阈值时回退到进程私有临时目录 + `allowed_directories` | DuckDB 不能原生读取 zip 条目，zipfs 扩展需联网安装且被沙盒拦截 |
| 3 | `parquet` 仅启用 Thrift 元数据 | `parquet` 启用 `arrow` + `zstd`（仍禁用 snap/brotli/lz4/flate2） | 归档表读写需要 Arrow；探测路径仍只解码元数据 |
| 4 | SQL 沙盒仅 `enable_external_access=false` | 追加 `lock_configuration`、禁用扩展自动加载、`InterruptHandle` 看门狗超时、语句类型白名单 | DuckDB 无原生查询超时；未锁配置时用户 SQL 可改写资源限制 |
| 5 | DuckDB 做 Hilbert/Z-Order | 由 Rust 计算 Morton / Hilbert 键后作为列注入 DuckDB | 核心无此函数；spatial/lindel 扩展需下载 |
| 6 | 第二阶段按列 Bloom Filter 实测 | 第二阶段改用 parquet-rs `ArrowWriter` 写出 $P_{opt}$（可按列控制 Bloom / 编码 / Codec），DuckDB 只负责抽样与排序 | DuckDB 写 Parquet 不支持按列开关 Bloom Filter |
| 7 | 「物理剔除远端写/删方法」 | 不引入 `aws-sdk-s3`；用 `reqwest` + `aws-sigv4` 自实现 GET/LIST；clippy `disallowed-methods` + CI 依赖审计 | SDK 写删方法无法剔除 |
| 8 | `--redact` 随机盐 | 支持 `--redact-salt-file` 共享盐；脱敏前先把字符串统计量转成秩，保住重叠分析能力 | 随机盐使两份脱敏快照无法 `diff`；哈希破坏序关系 |
| 9 | Lance 特性位列举 3 个 | 改为**已知位白名单 + 未知位整体熔断**，并按语义分级 | lance-table 15.0.0 已定义 0–22 共 23 个位 |
| 10 | Iceberg 用 `version-hint.text` / 最大 `v*.metadata.json` | 三级定位策略 + 显式 `--metadata` 入口；新增 v3（删除向量）识别 | Catalog 管理表的元数据名为 `NNNNN-<uuid>.metadata.json`，取最大文件名不可靠 |
| 11 | 未定义公式 | §5 给出 EBSF、重叠深度、Skyline、健康分、成本、回本次数的精确定义 | 不定义就无法做「精确吻合」断言 |
| 12 | 一次性交付 | 4 个里程碑，每个里程碑都必须达到生产质量、零 `todo!()`、全绿门禁 | 总规模约 2–4 万行，一次性交付不可验证 |
| 13 | 「九大病灶」只列了部分 | §6 完整列出 R1–R9 及阈值 | 原文缺项 |
| 14 | 未处理服务端忽略 Range | 回 200 时立即中断流并降级 | 否则可能整文件下载 TB 级对象 |
| 15 | 未处理非 Iceberg 的表格式目录 | 检测 `_delta_log/`、`.hoodie/` 时禁用孤儿判定并告警 | 裸 Parquet 视角会把 Delta/Hudi 的活跃文件误判为孤儿 |

### 0.2 已核实事实（2026-12-02）

| 项 | 结论 | 来源 |
|---|---|---|
| 工具链 | `rustc 1.97.0` | 本地 |
| `parquet` | 60.2.0，MSRV 1.88；`ParquetMetaDataReader::decode_metadata`、`ParquetMetaDataPushDecoder::{try_new(file_len), push_ranges, try_decode, try_decode_page_index}` 可用 | crate 源码 |
| `duckdb` | 1.20001.0，MSRV 1.88；`Appender::append_record_batch`、`Connection::interrupt_handle()` → `InterruptHandle`、`ArrowVTab` 可用 | crate 源码 |
| `prost` | 0.14.6；可手写 `#[derive(prost::Message)]`，无需 `protoc` | crates.io |
| `apache-avro` | 0.23.0，MSRV 1.89 | crates.io |
| Native Shell | `nsh-core / nsh-engine / nsh-js / nsh-bundler / nsh-testing / nsh-platform-{linux,macos,windows} / nsh-package / nsh-macros / nsh-extra / nsh-icon` 均为 0.8.0，MSRV **1.97**；Linux 后端为 GTK 4；无头测试入口 `nsh_testing::Headless`、`nsh_testing::tsx(path, registries)`；测试驱动含 `menu`、`drag` 模块 | crate 源码 |
| Lance 字段 ID | `-1` 不得落盘；`-2` 墓碑（已废弃列）；`-3` `_rowid`、`-4` `_row_created_at_version`、`-5` `_row_last_updated_at_version`（隐藏行血缘列） | `lance-table` 15.0.0 `pb/lance.table.rs` |
| Lance `DataFile` | 含 `fields`、`column_indices`、`file_size_bytes`、`base_id`、`file_metadata_size_bytes`（读取尾部元数据的建议长度） | 同上 |
| Lance Manifest 命名 | V1 `_versions/{version}.manifest`；V2 `_versions/{u64::MAX - version:020}.manifest`；游离版本 `_versions/d{version}.manifest`；提示文件 `_versions/latest_version_hint.json` | `lance-table` `io/commit.rs` |
| Lance 特性位 | 见 §3.3.4 全表 | `lance-table` `feature_flags.rs` |

### 0.3 M1 实现中的修订（2026-12-02）

| 项 | 结论 |
|---|---|
| MSRV | proto/core/cli 定为 1.90（`roaring` 0.12 的要求），已用 1.90 工具链实测 |
| Lance 死字节 | 除 `-2` 外，还包括数据文件中存在、当前 schema 已删除的字段（见 §3.3.3）。通过 pylance 公开 API 无法产生 `-2`，`-2` 由合成样本覆盖 |
| Lance 版本提示 | 已经 LIST 过 `_versions/`，不再额外读取 `latest_version_hint.json`（省一次请求），该文件归为 Active 元数据 |
| 传输预算 | LIST 页事后计费，可能超出一页（见 §3.2） |
| 路径改写 | 新增 `--rewrite-prefix`（见 §3.3.2），外部真值样本也依赖它在任意目录下复现 |
| S3 实现 | `reqwest` + 自实现 SigV4，已用 AWS 文档的 GetObject 示例向量验证 |

### 0.4 M2 实现中的修订（2026-12-02）

| 项 | 结论 |
|---|---|
| DuckDB 版本 | 引擎 2.0.1。duckdb-rs 的版本号编码为 `1.MAJOR_MINOR_PATCH`，`1.20001.0` 即 2.0.1；约束写为 `>=1.20001, <1.20100`，只跟随 2.0.x 补丁。沙盒所需设置（`enable_external_access`、`lock_configuration`、`allowed_directories`、`autoload/autoinstall_known_extensions`、`allow_community_extensions`、`max_temp_directory_size`、`memory_limit`）均已在 2.0.1 源码中核实 |
| 打开归档 | 整个文件读入内存，STORED 条目从缓冲区零拷贝切片，解码为 Arrow 后经 Appender 装入私有内存 DuckDB。**不实现临时目录回退**：DuckDB 的 parquet 扩展不编进来，沙盒里根本没有文件读取能力，攻击面更小；超过内存预算时返回 `E_ARCHIVE_TOO_LARGE`。core 禁用 `unsafe`，因此不用 mmap |
| 归档 chunks 表 | 额外存 `min_rank`/`max_rank`（按字段的稠密排名）。MCP 会话和证据 SQL 只用排名，不接触原值 |
| 数轴精度 | 原规格「取前 8 字节转 f64」在整数键上会塌缩（符号位翻转后落在 2^63 附近，f64 间距 2048）。改为每列以最小端点为原点，先算 u64 差值再转 f64 |
| R3 低基数豁免 | 「端点去重数 ≤ 16」只有在端点重复时才说明基数低；改为：有 `distinct_count` 用它，否则要求端点数 ≤ 16 且少于列块数 |
| R4 行组分支 | 加与文件分支相同的体量门槛（列块总字节 ≥ 2 × target），小表不误报 |
| R1–R9 证据 | 每条发现的证据 SQL 在沙盒中执行，其结果与 Rust 计算的受影响字节逐条一致（测试断言） |
| MCP | 手写 stdio JSON-RPC（换行分隔），支持协议版本 2026-07-28 / 2025-11-25 / 2025-06-18 / 2025-03-26 / 2024-11-05：`initialize` 开场按协商的旧版本；`_meta` 带 2026-07-28 的请求无状态地按新版本处理（`server/discover`、`resultType`、无 `ping`）。读循环与处理解耦，每个工具调用一个任务与取消令牌，支持 `notifications/cancelled` 与 `notifications/progress`；会话内存档按估算字节（2 GiB）LRU 淘汰。`simulate_relayout` 随 M3 加入 |
| 构建 | `libduckdb-sys` 在 dev/test profile 关闭调试信息（否则每份构建约 5 GB）；CI 与本地统一用 `--workspace` 构建，避免 feature 组合不同导致 DuckDB 重复编译 |

### 0.5 M3 实现中的修订（2026-12-02）

| 项 | 结论 |
|---|---|
| 排序位置 | 第二阶段的排序在 Rust 中用 Arrow（`lexsort_to_indices` / 曲线键 + `take`）完成，不经 DuckDB：任意 Arrow 类型都能排序，且省去一次往返。Z-Order 为 Morton 交织，Hilbert 为 Skilling 算法，坐标为各列的秩 |
| 编解码器 | 抽样要解码真实数据页，core 新增 `sample` feature 打开 parquet 的 snap/lz4/flate2(rust)/brotli（均为纯 Rust）；CLI 启用，core 默认构建仍只有 zstd（D4 照常审计默认构建） |
| 稀疏读取 | 每个被抽中的文件 1 次 Footer 读取 + 每个行组 1 次范围读取，交给自实现的稀疏 `ChunkReader` 解码 |
| Lance | 第二阶段不支持（需要 Lance 编码解码器，与 D1 冲突），返回 `E_UNSUPPORTED`；第一阶段与维护脚本可用 |
| 第一阶段公式 | 合并后行组数 N' = ⌈数据字节 / min(target, 128 MiB)⌉；字典序首列 EBSF' = 1/N'，后续列保守视为不变；曲线 k 列各为 N'^(-1/k)；未参与排序的列不变；第二阶段：样本按 G 个行组写出，其 EBSF 下限是 G^(-1/k)，因此只取样本超出自身理想值的倍数 η = max(EBSF_opt · G^(1/k), 1)，首列（或曲线各列）投射为 η · N'^(-1/k)；字典序后续列沿用实测比例 EBSF_before × (样本 opt/base)；结果钳制在 [1/N', EBSF_before] |
| 回本次数 | 扫描字节含 Footer 字节，因此小表合并文件即使排序无收益也可能回本（元数据读取减少），这是有意为之 |
| 性能 | 1 万文件 × 200 列的第一阶段测得：调试构建 < 300 ms 的门槛内通过；发布构建门槛 30 ms |
| 脚本 | duckdb/spark（Parquet 目录）、iceberg/spark（Iceberg，Spark SQL 存储过程）、trino（Iceberg 连接器）、lance-maintenance（pylance 15 API 已核实：`compact_files`、`optimize_indices`、`cleanup_old_versions`）。方言不适用时返回 `E_INVALID_ARGUMENT`；Iceberg/Trino 需 `--table`；不支持的曲线会降级并在脚本注释中说明 |

### 0.6 M4 实现中的修订（2026-12-02）

| 项 | 结论 |
|---|---|
| 开发与测试路径 | 只用 cargo：`nsh-testing`（feature `bundle`）在进程内编译 TSX 并以无头引擎运行，GUI 测试不需要 nsh CLI、显示器或 GTK。nsh CLI（crates.io 上的 `nsh-cli` 0.8，二进制名 `nsh`）只在发布工作流中用 `cargo install` 安装并执行 `nsh package` |
| rolldown | `nsh-bundler` 0.8 与 rolldown 1.3.x 的 `rolldown_std_utils` 不兼容，Cargo.lock 将 rolldown 系列固定在 1.2.13；canary 只在 0.8 内更新 nsh 包 |
| 桥接 | 一个 `#[module] Corecut`，函数的入参与返回值都是 JSON 字符串；状态全部在 Rust 的 `AppBridge` 中，TSX 每次请求后重读状态并在运行时轮询 `revision()`。同类请求以代号（generation）取代：旧请求被取消，迟到的结果被丢弃（抽样结果还要求计划未变） |
| 主窗口 | `mount` 一个普通根组件，即 nsh.json `window` 描述的隐式主窗口；显式 `<Window>` 在桌面上需要 `capabilities.windows` 授权（无头桌面测试发现），不再使用 |
| 菜单 | `Menu.setApplicationMenu` 一份菜单；macOS 用系统菜单栏，Linux/Windows 由标题栏中的 `MenuBar`（nsh/base）绘制，测试以 Linux 桌面环境点选菜单并应答打开/保存对话框 |
| 主题 | 浅色/深色跟随系统或手动切换；附加 Paper 主题经 `setTheme` 应用 |
| 输入事件 | nsh 的 `Input` 事件是 `onChange({ value })` 与 `onSubmit`，不是 React Native 的 `onChangeText` / `onSubmitEditing`（后者不会触发）；测试用 `type_text` 实际输入并断言输入到达了 Rust 端（地址栏、SQL、目标表） |
| 无头视口 | 无头引擎默认手机尺寸，测试先设为 nsh.json 的 1320×860，以免离屏文本缺失 |
| 打包 | CLI：Linux x86_64/aarch64、macOS aarch64、Windows x86_64 压缩包；App：Linux `--format deb`（nsh 以纯 Rust 写出，无需 appimagetool）+ tar.gz；macOS 为 ad hoc 签名的 .app，由 `hdiutil` 封装成 dmg（nsh 无 dmg 格式）；Windows 为默认的 zip（未签名的 MSIX 无法安装，待有证书再加）；全部附 SHA256SUMS，发布为草稿 Release |

### 0.7 v1.1：GUI 不再依赖 CLI 与环境变量（2026-12-03）

| 项 | 结论 |
|---|---|
| 目标 | v1.0.0 的 GUI 扫描只用默认值，预算、dry-run、S3 连接参数、Iceberg 元数据与脱敏盐只能经 CLI 或环境变量设置；macOS 从访达启动的 App 不继承 shell 环境变量。v1.1 把这些放进 GUI |
| 扫描选项面板 | 标题栏菜单 File → Scan Options…（mod+,）或空白页「Options…」打开侧栏，所有扫描入口共用（地址栏、Scan Folder…、拖入的目录）：最大请求数 / 最大传输 MiB（达到即生成部分快照）、凭证（默认链 / 指定 profile / 免签名）、endpoint、region、path-style、Iceberg metadata 文件、前缀改写、孤儿宽限小时、脱敏盐文件 |
| Dry run | 地址栏「Estimate」只列举并估算（文件数、元数据对象数、请求数、字节数），不替换当前数据集；估算卡片上「Scan now」以同样选项正式扫描 |
| 部分快照 | 预算截停时顶部显示警示条，说明指标仅覆盖已读取的文件 |
| AWS profile | core 的 `StoreOptions.profile` / `CredentialChain::with_profile`：显式 profile 优先于 `AWS_ACCESS_KEY_ID` 与 `AWS_PROFILE`（与 AWS CLI 的 `--profile` 一致）；profile 不存在、既无静态密钥也无登录配置时报 `E_INVALID_ARGUMENT`，不静默回退到实例凭证。`CredentialChain::profiles()` 从 credentials 与 config 两个文件列出 profile。CLI 同步新增 `--profile`（与 `--no-sign` 互斥） |
| 连接沿用 | 扫描成功后其连接参数保存在状态中，第二阶段抽样沿用同一连接 |
| 脱敏盐 | 选定盐文件后，同一盐导出的脱敏快照指纹相同，可互相对比（等价于 `--redact-salt-file`） |
| 仍仅 CLI | MCP 服务（`corecut mcp`）与价格配置（`--price-profile`） |

### 0.8 v1.2：算法修正、会话闭环与中文界面（2026-12-03）

| 项 | 结论 |
|---|---|
| 数轴 | 坐标取全列端点键最长公共前缀之后的 8 字节（§4 距离近似）。此前 Decimal 与共享 ≥ 8 字节前缀的字符串整列塌缩为一点：有序列 EBSF = 1.0、Skyline 退化，乱序列又被 R3 的低基数守卫放过 |
| Decimal scale | 同一字段跨文件 scale 不同时重标定到最大 scale，溢出丢弃边界（§4） |
| 第二阶段投射 | 样本只有 G 个行组，EBSF 下限为 G^(-1/k)；改为投射样本超出自身理想值的倍数（§0.5 第一阶段公式一行） |
| Lance | 无元数据提示的数据文件也读取全局缓冲区 0（行数与 schema），偏移越界或不可解码时忽略；单文件按描述符叶子字段映射列；`lance-maintenance` 有 ORDER BY 时只做排序重写，不再二次 `compact_files`，并提示重建索引 |
| 凭证 | config 文件中的静态密钥；SSO / role / `credential_process` profile 经 `aws configure export-credentials`；显式 profile 的 region 优先（§3） |
| MCP | `scan_dataset`、`simulate_relayout` 接受 S3 连接参数 |
| GUI 会话 | File → Close Snapshot（mod+w）回到空白页并保留扫描选项；File → Re-scan（mod+r）以当前选项重扫；拖入目录与命令行路径沿用扫描选项；普通路径不再按 URI 解码；复现命令对已打开的归档做 shell 引号，对未保存的扫描用 `<snapshot.corecut>` 占位 |
| GUI 视图 | 总览列行显示 EBSF，可排序列点击后在 Skyline 打开；模拟器只列出当前格式可用的脚本方言并随数据集切换；复制提示自动消失 |
| 中文 | 全部界面文字经 `nsh/i18n`（`locales/en.json`、`locales/zh-CN.json`），View → Language 在跟随系统、English、简体中文之间切换；规则标题与严重度在 GUI 内翻译；`nsh.json` 声明 `locales`，系统菜单随之本地化。core 与 CLI 的输出、错误信息保持英文 |
| 原生细节 | 快捷键提示按平台书写（macOS 为 ⇧⌘O，其他为 Ctrl+Shift+O）；分节标题改为句首大写；数值用等宽数字 |
| 发行 | release profile `strip = "symbols"`；Linux CLI 在 AlmaLinux 9 容器（glibc 2.34，gcc 11）内构建，CI 校验 glibc 依赖 ≤ 2.34（Debian 11 已于 2026-08 停止支持，其安全源已下线）；Tag 推送直接发布正式 Release |

### 0.9 v1.3：数轴、分区与快速扫描（2026-12-03）

| 项 | 结论 |
|---|---|
| 数轴 | v1.2 的「全列公共前缀之后 8 字节」仍会塌缩：负 Decimal 与非负 Decimal 首字节不同，`lcp = 0` 后只剩高 8 字节，而 Decimal(18,2) 的有效值全在低 8 字节；一个空串与一批长 URL 并存时同理。改为按类型取轴（§4.1）；`distinct_endpoints` 改按原始键计数 |
| 分区内指标 | 新增 `columns[].intra`（分区内 EBSF、平均深度、有序理想值、分区数）；R3 在分区表上按分区内指标判定，分区之间的自然重叠不再误报（§5.1、§6） |
| 发现 | 报告中的 `findings[].columns` 给出 `field_ids` 对应的列路径（不写入归档）；CLI 与 GUI 显示前 3 个 |
| `--no-orphans` | `ScanOptions.skip_orphans`（CLI `--no-orphans`、MCP `skip_orphans`、GUI 扫描选项）：关闭孤儿分析；Iceberg 只列 `metadata/`，Lance 只列 `_versions/`、`_indices/`、`_deletions/`，不再列举 `data/` 与表根目录。数据文件大小取自 manifest，修改时间缺失。其他目录照常整体列举 |
| `--curve` | 接受 `zorder`、`z-order`、`z_order`；复现命令输出 `zorder` |
| 凭证 | SSO / role / `credential_process` 写在 credentials 文件里也会经 AWS CLI 导出 |
| 列物理 | `inspect --column` 与 GUI 给出按字节计的 Page Index、Bloom 覆盖率（Parquet / Iceberg） |
| 模拟器 | 目标布局只有一个行组时给出说明（EBSF 必为 1.000）；GUI 在 Lance 数据集上隐藏 codec、Bloom 与抽样 |
| GUI | Skyline 微条加高并有选中态，切换列或重扫后选中自动清空；扫描选项面板可滚动、点击外侧关闭；证据抽屉按内容定列宽、可横向滚动和选择复制；告警标题、模拟器说明本地化 |
| 旧归档 | `findings.json` 是扫描时的记录，打开旧归档不重算；新的分区内指标只出现在 1.3 生成的归档中，`findings[].columns` 对旧归档同样生效 |

### 0.10 v2.0：作用域、写入归因、矩阵、微创重写与渐进扫描（2026-12-03）

| 项 | 结论 |
|---|---|
| 作用域 | `corecut-core::scope`：`All`、`Partition`、`Writer`、`RecentHours`、`Dirty` 五种切片，在内存中重新评估（§5.5）。CLI `inspect/sim --scope`、MCP `scope` 参数、GUI 作用域栏共用 |
| 写入归因 | `corecut-core::forensics`：写入端分组、提交时间线、锁定旧快照的引用、Fragment × 索引矩阵（§5.6）。CLI `inspect --forensics/--matrix/--scopes`，MCP `inspect_forensics`，GUI 第 5 视图（mod+5）与视图 2 的矩阵模式 |
| 微创重写 | `SimPlan.rewrite = dirty`：只重写有发现的分区（未分区表为脏文件），按收益排序；脚本为 DuckDB、Spark、Iceberg、Trino 生成精确分区条件（仅恒等分区，变换分区回退全表并注明）（§7.4） |
| 裁剪漏斗 | `SimPlan.query`：点查或范围查询（可加分区过滤），给出重写前后四级字节（§7.5）。第 4 级只计 Bloom（按 1% 误判率）与 Lance 标量索引；页索引只报告覆盖率，不计入裁剪 |
| 渐进扫描 | GUI 扫描 S3 上的 Iceberg / Lance 表时先以 `skip_orphans` 展示元数据树结果，再在同一请求内完成整表列举并替换数据集，保留视图、列、作用域与方案；Esc 取消第二阶段保留第一阶段结果（§9.3）。第二阶段是一次完整扫描，会再次读取文件尾部 |
| 兼容 | 归档格式不变（`corecut.archive/v1`）；1.x 归档可直接使用作用域、写入归因、矩阵、微创重写与漏斗，这些都从数据集表现算。`findings.json` 中的评估仍是扫描时的记录，切片后的评估在打开时重算 |

### 0.11 v2.1：分区内判定、增量对账、整表投射与作用域闭环（2026-12-03）

| 项 | 结论 |
|---|---|
| 分区内脏判定 | ≥ 2 个分区时，R3 在每个分区内单独按阈值判定（`rules::r3_local`）：干净历史分区把整表的分区内 EBSF 稀释到阈值以下时，乱序分区仍记为脏（§5.5）。R1/R2/R4/R6/R7 本身是按文件或列块的阈值，仍以整表触发为前提，避免噪声。R5 是索引覆盖缺口，不是分区倾斜 |
| 微创重写键列 | 方案未给排序列且整表 R3 未触发时，取分区内超阈值的列，按 `EBSF × 字节` 排序，最多 2 列；Parquet / Iceberg 的微创方案自动按首列排序，脚本同步（§7.4） |
| 整表投射 | 微创方案的投射与漏斗以整个快照计算：之前 = 整表，之后 = 未动的文件 + 选中部分的投射。重写字节与可回收字节只算选中部分；分区内 EBSF 按行加权合成（§7.4） |
| Lance 索引 | 第 4 级对 Lance 标量索引按页估算（每页 8192 行），不再按 fragment 数；压缩后 `optimize_indices` 覆盖全部 fragment，排序重写后脚本按类型重建标量索引（`create_scalar_index`），向量索引只注明（§7.5） |
| 增量对账 | `scan::reconcile`：渐进扫描的第二阶段只列举整个位置，用第一阶段保留的格式分类器补齐列举行与孤儿判定，不再读取任何对象；结果与单次完整扫描逐行一致（§9.3） |
| 作用域闭环 | 证据 SQL 跟随当前作用域（`SandboxSession::from_snapshot`、CLI `sql --scope`、MCP `run_evidence_sql` 的 `scope`）；`diff` 的列增加分区内 EBSF；视图顺序改为 总览 / 分布 / 归因 / 模拟 / 对比（mod+1..5）；作用域栏增加全部分区的选择器（最多 1000 个） |
| 兼容 | 归档格式不变；新字段均为 `serde(default)` 且为空时不输出，旧 JSON 与归档照常读取 |

### 0.12 v2.2：分区内全部规则、微创收益、偏好与工作台手感（2026-12-04）

| 项 | 结论 |
|---|---|
| 分区内判定 | ≥ 2 个分区时，`scope::partition_findings` 一次遍历把行按分区分组，对每个分区按 `--scope partition=P` 完全相同的方式评估 R1–R4、R6、R7；触发的规则把该分区的文件标为脏（`Finding.file_ids`，计算得到、不入档）。不变量：任何单独切片会触发上述规则的分区，在整表 `ScopeChoices` 中都有脏字节，并属于 `Scope::Dirty` |
| 微创收益 | 收益 =（多余扫描 + 删除/死字节 + 重新压缩节省 + 合并小文件省下的 footer + 重新纳入索引的字节）/ 组字节。重新压缩用方案的 codec，未指定时按脚本实际写出的 ZSTD；PLAIN 回退按 25% 字典收益估计。所有有脏文件的组都被选中，收益只决定排序（§7.4） |
| 投射 | ≥ 2 个分区时文件数与行组数按分区分别取上限后相加，每个分区至少一个文件；未指定 codec 时未压缩列按 ZSTD 投射。微创方案的 `Freed` 取选中部分的删除与死字节，加整表的孤儿与历史字节；整表行组多于 1 时不再出现“单行组”提示 |
| 第二阶段抽样 | 微创方案只抽样选中的文件，按自动排序列排序并测量 |
| 偏好 | 外观、语言、连接相关扫描选项与最近 10 个数据源存于框架的应用存储（`Storage`，测试中为内存）；最近数据源在打开成功时记录，位置已清洗凭证 |
| 工作台 | 标题栏数据源即快速切换（mod+K）；发现卡片“模拟修复”；任意列可点；单栏可编辑 SQL 抽屉（三档高度）；重新扫描并对比（mod+Shift+R，内存中完成）；对比视图双槽位；宽表列选择器；分段控件；原生右键菜单（`Menu.popup`）；macOS 隐藏窗口内菜单栏 |

### 0.13 v2.3：规模与可解释性（2026-12-04）

| 项 | 结论 |
|---|---|
| 一次计算 | 分区判定在快照生成或打开时算一次，存于 `Assessment.partitions`（不入档）；脏集合、作用域选项、统计、归因、微创重写都读它。`scope::PARTITION_PASSES` 计数，测试保证作用域切换不再逐分区评估 |
| 后台切片 | GUI 作用域切换改为后台任务（`JobKind::Scope`），切片与派生报表在锁外计算，新的作用域取代旧的，只装回切出它的那个数据集 |
| 分区门槛 | `RuleConfig.partition_scaled`（默认开）：分区内判定与单个分区作用域使用 `for_partition()` 门槛，R2 列下限降为 `r2_min_partition_column_bytes`（4 MiB），R4 去掉整表规模保护（`r4_min_total_targets` = 0）。整表评估不变；旧配置读入时默认开启 |
| 可解释 | `Overview.hotspots`：分区内触发的规则、涉及列、文件与字节（最多 20 个）；`ScopeChoice.rules`：使其文件变脏的规则。CLI、MCP（JSON）与 GUI 同步显示 |
| 假设 | `Projection.assumptions`：编解码器系数、排序理想值、字典收益、行均匀分布、Bloom 误判率、Lance 页行数；第二阶段测到的标为已测量 |
| 长列表 | 概况列、写入端、Fragment 矩阵改用框架的虚拟化列表 |
| 重新扫描并对比 | S3 上的表先按元数据给出对比，再以增量对账补齐孤儿 |

### 0.14 v2.4：原生工作台（2026-12-04）

| 项 | 结论 |
|---|---|
| 信息架构 | 侧边栏按排查顺序组织页面：概要、发现（逐条：是什么、为什么、在哪里、怎么修）、列、分区（≥ 2 个分区时）、Zone Map（Lance 为片段与索引）、写入方与历史、修复计划、对比；mod+1… 随可见页面编号。桥接 `View` 新增 `findings`、`columns`、`partitions` |
| 标题栏 | 数据集切换（mod+K）、作用域菜单（整表 / 只看需重写的文件 / 最近写入 / 全部分区 / 全部写入方，可筛选）、工具栏（重新扫描、重新扫描并对比、证据面板）；非 macOS 下窗口内菜单栏 |
| 原生控件 | 全部使用 nsh/base 的 Button、Toggle/ToggleGroup、Switch、Select、Tabs、Tooltip、DataTable（排序、选择、右键菜单、键盘）；图标为 Lucide（ISC，以 SVG data URI 内置，由 `corecut-native` 的 `<Icon>` 绘制，无新依赖） |
| 设置 | 独立设置窗口（`Window.open`，mod+,）：通用、扫描、连接、隐私；macOS 放在应用菜单，Windows/Linux 放在文件菜单；无窗口的平台以浮层显示 |
| 权限 | `nsh.json` 增加 `application`（否则 macOS 应用菜单被拒绝）、`clipboard`（否则复制脚本等静默失败）与 `windows`（设置窗口）；`network.hosts` 仍为空 |
| 修复计划 | 未改动的计划提示“从一条发现开始”；样本大小取 min(64 MiB, 数据量)；脚本面板默认折叠；假设与说明按语言显示 |
| 文案 | 指标附解释（悬停提示）、复数、错误码转为句子、术语改为可读名称（重叠度、每次查询读取等），中英文同步 |
| 打包 | Linux App 改在 Ubuntu 24.04 上构建（nsh GTK 后端需要 GTK 4.14），glibc 下限 2.39 |

### 0.15 v2.5：可交付（2026-12-04）

| 项 | 结论 |
|---|---|
| 报告 | `corecut_core::document`：同一渲染器输出 Markdown 或单文件 HTML（无脚本、无外部资源、浅/深色、可打印）；所有文字可替换，App 传入当前语言的标签。内容：概要、逐条发现（影响、列、分区、原因、修法）、问题集中的分区、最大的列、修复计划（含脚本）、扫描备注。CLI `corecut report`，App“文件 › 导出报告”与概要页按钮 |
| 门禁 | `scan`、`inspect`、`report` 支持 `--fail-on <severity>`：存在不低于该级别的发现时退出码 6；`--annotations github` 把每条发现以 GitHub Actions 注解写到 stderr |
| 历史 | 扫描选项 `history_dir`：每次扫描（含两阶段扫描的最终结果）另存一份 `<名称>-<时间>.corecut`；`archive::peek` 只读 manifest 与 findings.json（校验和照验）列出时间线，不解码表 |
| 计划 | 计划按数据集保存在偏好中（最多 8 个）；`project_plan` 在当前快照（含作用域）上投射而不改变当前计划；脚本可另存为文件 |
| 状态 | 桥接的轻量状态：数据集、投射、作用域选项、对比与可排序列按指纹单独传递，未变化时 TSX 复用同一对象；列物理、写入归因、矩阵只在数据集、作用域、列或快照时间变化时重新读取。2000 文件 × 120 列 × 400 分区时，一次状态更新的应用开销从约 65 ms 降到约 5 ms |
| 原生 | 主窗口记住位置与大小；文件 › 最近打开；帮助 › 规则说明（独立窗口）；长任务在 Dock / 任务栏显示进度，App 在后台时完成后发系统通知（`notifications` 权限）；侧边栏可拖动调整宽度 |
| 测试与 CI | 测试按 nsh.json 的权限运行，新增剪贴板内容、菜单、导出文件、计划、历史与规则窗口的断言（去掉剪贴板权限时测试失败）；CI 增加 `nsh check` 类型检查与规模基准（只报告） |

### 0.16 v2.6：在表所在的地方打开它（2026-12-05）

| 项 | 结论 |
|---|---|
| REST catalog | `corecut_core::catalog`：位置若是 Iceberg REST catalog 的 loadTable 地址（`…/v1/{prefix}/namespaces/{ns}/tables/{t}`），先以一次 GET 取得 `metadata-location` 与 `metadata.location`，再按显式 `--metadata` 扫描；CLI 与 App 共用（App 的位置输入框、最近打开与重新扫描都接受该地址）。认证只有 `CORECUT_CATALOG_TOKEN` 中的 bearer token，只发往 catalog、不写入快照或偏好；401/403 给出设置 token 的提示 |
| 不做 | OAuth2、SigV4（Glue、S3 Tables）、catalog 下发的存储凭证、列出命名空间或表、App 中专门的 catalog 界面 |
| 历史 | CLI `scan --keep-history <dir>`，与 App 共用 `archive::keep_in_history` 的命名（`<名称>-<时间>.corecut`），定时扫描与 App 的历史页同一条时间线 |

### 0.17 v3.0：按真实查询代价诊断（2026-12-05）

评估见 `docs/evaluations/v3.0-evaluation.md`。

| 项 | 结论 |
|---|---|
| 纠错 | v3 删除向量：一个 Puffin 文件中的每个 DV 都计入其数据文件（按 `(file_path, referenced_data_file, content_offset)` 区分条目）；目标数据文件已不在任何保留快照中的位置删除（按 `referenced_data_file` 或 `file_path` 字段 2147483546 的上下界判断）标为 `skipped:dangling`，不计删除行；跨多个数据文件的 Puffin 文件标为 `skipped:spread`；等值删除的 `record_count` 是删除键数，只在 R6 的 detail 中报告。当前 schema 已删除、但旧文件中仍有的 Iceberg 列（按字段 ID）计为死字节（R7），不进入其他规则。元数据靠编号启发式选出、且存在不在其 `metadata-log` 中又不比日志更旧的元数据文件时，关闭孤儿分析；没有修改时间的未引用文件视为在宽限期内。deprecated `min`/`max` 只对有符号排序的类型采信。字符串键保留 128 字节。低基数保护不再因单行组分区失效。Lance `_refs/tags/` 固定的版本视为被引用 |
| 查询键 | `corecut_core::keys`：查询用来过滤的列。优先级：用户声明（`RuleConfig.keys`；CLI `--key`、MCP `keys`、App 列页开关，按数据集记在偏好里）＞ 表的声明（扫描时记入 `DatasetMeta.table_keys`：Iceberg 默认 sort order 的源列与 identifier 字段、Parquet 多数文件首个 `sorting_columns`、Lance 标量索引列）＞ 布局推断（判定 EBSF ≤ 0.5 的最有序可排序列，时间列优先）。都没有时 R3 不判定，评估给出候选列。`Assessment.keys` 记录所用的键；切片与分区判定沿用整表的键 |
| R3 | 只判查询键；在行组与整文件两层上判定（`ColumnStats.files`：每个文件按其列块并集为一个区间、按文件字节加权，分区表在分区内计算）。`ratio` = 最差查询键上每次查询多读的数据占比（max(EBSF − 理想)），`affected` = ratio × 活跃数据字节 |
| 严重度 | 按影响 `w × x` 定级后，再按受影响字节封顶：< 1 GiB 最高 Low，< 10 GiB 最高 Medium，< 100 GiB 最高 High；R4 按合并能减少的文件（或行组）数封顶：< 1000 Low，< 10000 Medium，< 100000 High |
| R4 | 不再有整表规模保护（`r4_min_total_targets` 默认 0）；文件数 ≥ 4 × 理想文件数（每个分区 ⌈字节 / target⌉ 之和）才触发；小行组按文件内理想行组数判断。需重写的小文件只取能按 4:1 合并的分区中的文件 |
| 旧快照 | `Assessment.rules_version`（3）。打开或 peek 2.x 归档时按 3.0 规则重新评估（沿用其阈值）。归档表新增列（`dataset_meta.table_keys`、`fields.extra_bytes`）在旧归档中缺失时取默认值 |
| 大表 | 数据文件超过 1000 个的 Iceberg 表（按 manifest list 的文件计数）默认由 manifest 建模：对查询键与至多 6 个时间、整数列，按 manifest 的 `lower_bounds`/`upper_bounds`/`column_sizes`/`null_value_counts` 每个文件建一个列块（与 footer 同样的键编码，时间统一为微秒）；其他列的字节累计到 `fields.extra_bytes`；footer 只读按路径 FNV 哈希抽出的约 200 个文件（`--full-footers` 全读），文件 `probe` 记为 `skipped:manifest`，警告 `W_FOOTER_SAMPLE`。R1、R2 与小行组在有 footer 的文件上测量后按字节外推；写入方分组只含有 footer 的文件（`Forensics.writers_sampled`）。footer 改为流式处理（`ScanCtx::probe_each`），fragment 查找用索引。规模门禁：100 万文件 × 50 列、仅元数据，扫描加评估加归档 < 5 分钟、峰值 RSS < 4 GB。Delta（6.0）：活跃数据文件超过 1000 个时同样只读约 200 个抽样文件的 footer，其余文件由 `add.stats`（或检查点的 `stats_parsed`）建模：`numRecords` 为行数，查询键与至多 6 个时间、整数、小数列取 `minValues`/`maxValues`/`nullCount`（按列映射的物理名查找）；日志不记列大小，按抽样 footer 中各列占文件字节的比例分摊，其余列累计到 `fields.extra_bytes`。截断的字符串最大值按前缀加 `0xFF` 作上界，毫秒精度的时间戳最大值扩到该毫秒末；字符串前缀短于 64 个字符（`delta.dataSkippingStringPrefixLength`，默认 32）的列与日志里没有统计的查询键（`delta.dataSkippingNumIndexedCols`，默认前 32 列，或 `delta.dataSkippingStatsColumns`）退回抽样 footer 判断，警告 `W_DELTA_STATS_LIMITED` |
| 投射 | 编解码器系数按每种 codec 实际持有的字节加权；只有排序首列的读取比例（分区表取分区内）降到原来的 90% 以下才给出回本次数，否则说明不会减少读取；只合并文件的方案说明全表扫描打开的文件数变化 |
| 预测与实际 | `prove::prove(before, after, queries, plan, measured, show_values)`：逐条查询给出改写前、预测、改写后读取的字节数与结论（实际不超过预测 +25% 或多出不超过全表 2 个百分点为 `delivered`；预测有收益但实际仍读原来的 90% 以上为 `not_delivered`），并从元数据核对存活行数与列。读取量由 `workload::reads` 在记录的 min/max 上重放，预测由 `workload::predict` 按分区推演；未抽样时，若乱序的排序列超过全表字节的 25%（`prove::TOLERANCE`），排序能让它缩小多少未知，不给预测（`wide_key`）。CLI `prove`；App 的“重新扫描并对比”在有计划时于对比页显示 |
| 减法 | CLI 列表只对查询键显示读取比例与文件比例，并附图例；`scan` 末尾给出下一步命令；修复计划输出改为“按 X 查找读取 A → B”，不适用的漏斗阶段不显示。App 修复计划默认只显示排序列、codec 与目标文件大小，其余收进“更多选项”；结果首格为读取比例 |

### 0.18 v3.1：全面加固、多表分诊与清理安全护栏（2026-12-05）

评估见 `docs/evaluations/v3.1-evaluation.md`。

| 项 | 结论 |
|---|---|
| Manifest-First 一致性 | `fields.extra_bytes` 贯穿 `rules::column_stats` 压缩比、`sim::project` 非列块占比与 `meta_after` 分母、`scope::slice` / `partition_datasets` 按比例缩放、`forensics` 写入端占比、`sim::funnel` 仅统计探测文件的 Bloom/页索引覆盖率，以及 R2/R4 证据 SQL |
| 格式纠错 | Iceberg 将当前主快照与非主分支/标签 `refs` 严格隔离，后者不计入活跃数据与列块，通过 `Forensics.ref_pinned_bytes` 报告；支持 `vN.gz.metadata.json` 与裸 UUID 元数据文件；Parquet `TIME_MILLIS`/`TIME_MICROS` 对齐 `KeyKind::Temporal`（微秒）、deprecated `min`/`max` 仅限 `INT32`/`INT64`、零分配 Thrift field-8 加密检查；Lance v2.0 空 `column_indices` 回退、`--no-orphans` 纳入 `_refs/`、排除系统索引并合并 delta 索引段 |
| 查询键与规则 | 复合 Iceberg sort order 只取首列；Lance 自动查询键只采信有序标量索引（`btree`/`zonemap`）；R3 整文件重叠增加 `mean_overlap_depth` 守卫；修复 `byte_gap` 127 字节前缀下溢与 `pieces` `i128` 累加器；写入端 EBSF 支持分区表分区内计算 |
| 安全加固 | MCP 使用 `ConfinedLocalReader` 强制限制本地读/符号链接与 `--metadata` 在 `--allow-root` 内，自定义 `endpoint` 强制 `anonymous: true` 防凭证外泄，限制输入行长（4 MiB）、缓存数（64）、抽样上限（512 MiB）与预算；SQL 沙箱支持嵌套块注释、`$$` 字面量、拦截 `EXPLAIN ANALYZE` 写语句并流式限流（16 MiB）；HTTP/Catalog/IMDS 禁用自动重定向并校验字节数；清理脚本注释与 GitHub 注解防换行注入；`archive::peek` 改用 `File` 实现 O(1) 定位并强制 `STORED` 与大小上限 |
| 多表分诊 | 复用 `--keep-history <dir>` 目录与 O(1) `archive::peek`，零新依赖、零新页面：CLI 新增 `corecut rank <dir>`（支持 `--sort`、`--top`、`--fail-on`、`--annotations github`、`--json`）；App 历史页新增“当前数据集 / 全部数据集”切换，按可回收浪费排序并点击即开 |
| 清理安全护栏 | 未启用或未完成孤儿分析时脚本自动省略 `remove_orphan_files` 并输出 `SAFETY:` 预警；对宽限期内未引用文件、短保留期与非主引用锁定快照发出预警；修正 Spark/Iceberg/Trino 编解码器名、Parquet 全表重写保留 Hive 分区与单文件 DuckDB 路径 |
| 兼容 | 归档格式保持 `corecut.archive/v1`；新增字段均可选；零新依赖 |

### 0.19 v3.2：审查修复与依赖升级（2026-12-09）

依据：对 3.1.0 的全面审查（核心正确性、安全与健壮性、上手实测），以及底层依赖的新版本。一次发布完成，不拆分。

| 项 | 结论 |
|---|---|
| 脚本转义 | Spark/Iceberg 方言的字符串字面量按 Spark 规则转义（`\` 与 `'` 均以反斜杠转义；`''` 在 Spark 中不是转义引号）；分区值在最后一步按方言加引号（`Lit::Str`/`Lit::Raw`）。DuckDB、Trino 仍为 ANSI 转义 |
| 凭证与外联 | S3 region 必须是区域名（`[a-z0-9-]{1,32}`），它是接收签名请求的主机名的一部分；catalog token 只经 https（或本机）发送 |
| MCP | `output` 只能是新的或已有的 `.corecut` 文件；http(s) 位置必须是公网主机（拒绝回环、私网、链路本地与元数据服务）；未给预算时默认 200,000 次请求、4 GiB；`target_file_mb` 上限 1 TiB（`sim::MAX_TARGET_FILE_MB`）；skyline 不返回坐标轴跨度；新增 `rank_datasets` |
| 输出转义 | 终端输出中的控制字符以 `\u{…}` 显示；Markdown 报告每行转义 HTML |
| 历史文件 | `<名称>-<YYYYmmdd-HHMMSSmmm>-<数据集 ID 前 8 位>.corecut`，已存在时追加 `-2`、`-3`，从不覆盖 |
| R3 | 比例 = 多读的数据（行组）与打开文件的代价（footer 与索引字节占比 × 文件层多开比例）中的较大者；只有文件层重叠、行组可裁剪时不再按全部字节计 |
| 分支与标签 | 只被非当前分支/标签引用的数据文件（`probe = skipped:pinned by ref`）不计入活跃数据、R4、压实分组与任何比例；`ref_pinned_bytes` 只统计这些文件 |
| 大表 | Iceberg 字符串列的 manifest 边界按表的 metrics mode 判断：截断长度不足 64（默认 `truncate(16)`、`none`、`counts`）时不建逐文件区间，由抽样 footer 判断；行组重叠只用读过 footer 的文件；manifest list 无文件计数时用当前快照 summary 的 `total-data-files` |
| R4 | 只计能按 4:1 合并（分区内）的小文件 |
| 查询键 | 无法判断顺序的键（低基数、布尔）列入 `QueryKeys.unjudged`；表自身的键全部如此时改由布局推断 |
| diff | 两侧查询键不同时，after 按 before 的键重新评估，并给出 `W_DIFF_KEYS_ALIGNED` |
| 规则版本 | `RULES_VERSION = 4`：3.0/3.1 的归档打开时重新评估，复合 sort order 只保留首列 |
| 修复计划 | 未给 `--order-by` 时按首个查询键排序（Parquet、Iceberg）并说明；脚本按投射的计划生成；精准重写只在读取确实减少时声称消除多余扫描 |
| 预测核对 | 读取比例按百分点判定（2 个百分点内或相对 25% 内）并以百分点显示（`Checked.in_points`） |
| rank | 浪费 = 可回收字节 + 最大的布局或编码发现（R1–R6）的字节，不再重复计算；`--sort` 只保留 `waste`（默认）与 `health`，`reclaimable`、`files` 作为 `waste` 的别名 |
| R1 | 只在同一列有的列块保持字典、有的列块退回 PLAIN 时触发；全部 PLAIN 的唯一值列不再报告；修法不再建议改用 ZSTD |
| 脚本 | Trino 孤儿清理阈值至少 168h；Lance 脚本不再输出不存在的孤儿步骤说明 |
| 措辞 | CLI 与 App 列页统一为“一次查找读取 X%”，只对查询键显示；对比页隐藏两侧都为 0 的增量卡片 |
| Native Shell 0.9 | `nsh-*` 0.8 → 0.9；拖入网页链接（0.9 起随 drop 提供 `links`）即作为位置扫描；App 规模基准同时报告 nsh 的工作量计数（layouts、text measures、mounted items），与机器无关 |
| Parquet 60 | 写入端截断的字符串 max（`is_max_value_exact = false`）扩展为前缀 + `0xFF`，区间仍能覆盖全部值 |
| 兼容 | 归档格式保持 `corecut.archive/v1`；`fields.extra_bytes` 等新列在旧归档中取默认值；零新依赖 |

### 0.20 v4.0：原生图表、即时响应、读懂当前格式（2026-12-12）

依据：`docs/evaluations/v4.0-evaluation.md`（对 3.2.0 的核心、App 与外部格式的全面审查）。判断不变，呈现、速度与格式覆盖面质变；一次发布。

| 项 | 结论 |
|---|---|
| MCP 网络 | `serve` 进程内所有连接自行解析域名并拒绝内网地址（回环、私网、链路本地、共享地址、0.0.0.0/8；IPv4 映射的 IPv6 同样判断）；结尾带点的主机名按去点后判断；`endpoint`、归档中记录的位置、catalog 返回的 endpoint 与 `uri` 同规则。`corecut mcp --allow-internal-hosts` 由启动者显式放开（本机 MinIO 等） |
| 采样 | 阶段 2 解码字节上限 = `sample_mb × 4`，夹在 64–768 MiB；超出即停止并在 `SampleReport.truncated` 标明 |
| 元数据大小 | 列表中已知大小的元数据对象同样受 256 MiB 上限约束 |
| 一致性 | 漏斗、`inspect --column` 与精准重写排名都在 R3 的单元上计算（`rules::units_of`）；多键时精准重写收益取最差键，不再累加 |
| 脚本 | Trino：排序或换编码时 `file_size_threshold` 取最大文件之上，并设置 `target_max_file_size`；分区值为 decimal/binary 时不写字面量（整条改为全表重写并说明），uuid 为文本；嵌套排序键逐段加引号 |
| 证据 SQL | R1 与规则同一条件（列有字典且某列块 PLAIN 比例低于阈值）；R4、R7 与概览排除 `skipped:pinned by ref` |
| 删除文件 | 只被分支/标签引用的删除文件不计入 R6 与总量；Iceberg 用数据序列号判断位置删除是否作用于数据文件（删除序列号 ≥ 数据序列号） |
| R9 | 含以 `.` 或 `_` 开头、且不含 `=` 的路径段的文件视为隐藏文件，不算孤儿（与 Iceberg `remove_orphan_files` 一致） |
| R1 | 有字典页的列块中，任何非字典编码（PLAIN、DELTA_*）的数据页都算回退 |
| 规模 | 按分区评估逐个构建、逐个丢弃，表级 manifest 字节只算一次；历史 manifest 条目不保留统计 |
| 规则版本 | `RULES_VERSION = 5` |
| 状态推送 | 任务运行时 App 以 `Corecut.waitRevision(rev, idle_ms)` 跟随 bridge：有变化即返回，至多 100 ms 返回一次；空闲时不挂起任何原生调用（挂起的调用会让 App 一直处于忙碌），只每 400 ms 比较一次 revision 数字；同一 revision 只重读 `busy`；`drawer`、`scope_summary` 为独立部分 |
| 异步 | 列视图、写入方、片段矩阵、历史、脚本与方案投影在 bridge 的阻塞线程池上执行，TSX 经 `resource()` 读取 |
| 虚拟化 | 范围菜单、列选择器为 `List`；查询结果列宽与单元格每个结果只算一次 |
| 性能预算 | `scale_bench` 在 CI 中断言：空闲 1.5 s 内 layouts 与 text measures 为 0；打开范围菜单挂载 ≤ 2000（3.2 为 13,698）；树图至多 120 块 |
| 图表 | 全部使用 Native Shell `Plot`（键盘逐点、读屏描述、跟随减少动态效果）；新增数据只有 `Overview.file_sizes`（存活数据文件按 2 的幂分桶） |
| 平台 | `singleInstance`；`secondInstance` 只接受路径参数；扫描中退出需确认；后台长任务结束时 `requestAttention`；Windows/Linux 菜单在标题栏左侧；关闭数据集为 ⇧⌘W（仅主窗口），⌘W 关闭窗口；侧栏宽度、开合与证据区高度写入偏好；首帧前应用外观与语言；数字分组与时间按系统区域 |
| 格式 | v3 表同时存在 v2 位置删除与删除向量时 `W_MIXED_DELETES`；REST catalog 请求 `X-Iceberg-Access-Delegation: vended-credentials`，取 `storage-credentials`（最长前缀）或 `config` 中的 S3 密钥、endpoint、region，用户显式设置者优先；min/max 为 NaN 的列块不建区间；ALP 编码与 Lance 2.3+ 文件 `W_NEWER_ENCODING`；Lance 片段报告文件格式版本，混用时 `W_MIXED_FILE_VERSIONS` |
| 兼容 | 归档格式不变；新字段在旧归档中取默认值；零新依赖 |

---


### 0.21 v5.0：Delta Lake、多核解码、凭证与 MCP、Native Shell 0.10（2026-12-17）

依据：`docs/evaluations/v5.0-evaluation.md`。一次发布，零新第三方依赖。

| 项 | 结论 |
|---|---|
| Delta | 含 `_delta_log/` 的目录按 Delta 读取：`_last_checkpoint` → 最新完整 checkpoint（经典、多部分、v2 + sidecar）→ 其后的提交；提交缺号报错，checkpoint 不可用时回退更早的或从 0 回放并 `W_DELTA_CHECKPOINT_FALLBACK`；存活文件以（路径, DV id）为键；保留期内的 remove 为历史而非孤儿，孤儿宽限取 max(`--orphan-grace`, 保留期)；DV 基数进入 R6；列映射按逻辑名报告；`delta.clustering` 为查询键；reader feature 白名单之外或 minReaderVersion > 3 报 `E_UNSUPPORTED`；variant 只识别（`W_DELTA_RECOGNIZED_ONLY`）；`--as-parquet` 保留旧读法 |
| 脚本 | Delta：Spark `OPTIMIZE [WHERE] [ZORDER BY]` / `CLUSTER BY`、`REORG … APPLY (PURGE)`、`VACUUM RETAIN`；Trino `optimize`、`system.vacuum`；DuckDB 只读 `delta_scan` |
| R10 | variant 切分浪费：残留 `value` 占值字节 ≥ 50%，或某个 `typed_value` 列 ≥ 90% 为空；列小于 16 MiB 不判 |
| R2 | 一列所有列块都有 SizeStatistics 时用未编码字节，否则沿用估算 |
| Iceberg | 无目标文件的位置删除只作用于同一 spec、同一分区中更早的数据文件；DV 行数取 Puffin footer 的 `cardinality`；`W_ROW_LINEAGE`、`W_ENCRYPTED` |
| 路径 | `s3n://` 视同 `s3://`；比对删除目标与孤儿前统一 scheme 并合并连续 `/` |
| 解码 | footer 与 manifest 在核数大小的阻塞线程池上解码，I/O 并发不变；合成字段 id 按首个文件与列位置编号，结果与到达顺序无关；同一 schema 只解码一次；不能作排序键的列跳过统计 |
| 采样 | 文件中列名与表不同（Delta 列映射、Iceberg 重命名）时按 Parquet field id 对应到表的列名 |
| 凭证 | catalog 下发的临时凭证到期前 5 分钟刷新（优先 catalog 声明的 credentials 端点），失败则沿用旧凭证至真正过期；`AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`；IRSA 经 STS `AssumeRoleWithWebIdentity`（POST，令牌在表单体中；除 IMDS 令牌外唯一的写方法请求）；顺序：环境变量 → web identity → profile → 容器 → IMDS |
| HTTP | 响应体中途断开时按剩余区间续读，以 ETag `If-Match` 固定版本；列表带 `encoding-type=url`；一页装得下的前缀只发一次请求，否则按 `/` 分区（至多 3 层）并行列出 |
| MCP | 读循环与调用分离：`ping` 即时应答，`notifications/cancelled` 取消调用且不回复，带 `progressToken` 的长调用发 `notifications/progress`（≤ 5 次/秒）；协议 2026-07-28（`_meta` 代替 `initialize`、`resultType`、`server/discover`）与旧版本并存；工具带 `title`、`annotations`、`outputSchema`；存档缓存按约 2 GiB 字节上限 LRU |
| App | Native Shell 0.10；macOS source list 侧栏（`SplitView` 宽度 min/ideal/max）与 Dock 最近数据集；快捷键由 `keystrokesFor` 显示；系统保存对话框 + 在文件管理器中显示；历史移到废纸篓；拖放列/分区到对比、范围与 SQL；⌘F 查找；`accentColor`、字号；`role="status"`；鼠标前进后退；分区 × 时间热力图（`Cell`，≤ 120 分区 × 24 段）；按（存档, 范围）缓存派生报告 |
| 性能预算 | `scale_bench` 用 `WorkCounts::since`，覆盖打开快照、切换分区与每一页，并设缓存命中下限；新增 10,000 列 × 200 文件用例（2,000 文件即 2,000 万列块，超出 16 GB 的 CI 机器） |
| 规则版本 | `RULES_VERSION = 6` |
| 兼容 | 归档格式不变，新字段取默认值；含 `_delta_log/` 的目录结果改变（已删除文件不再计入） |
### 0.22 v7.0：决策与脚本（2026-12-22）

| 主题 | 修订 |
|---|---|
| 查询键 | 从布局读出的顺序只是候选（`QueryKeys.layout`，来源 `inferred`），不进入 `keys`：不计分、不触发 R3、不驱动 `--auto`。需要声明的键、表自身的键或 `--query` |
| 排序后的读取 | 逐分区推算：不带分区过滤的查找在每个分区各开一个行组，整表 `ebsf_after` 是各分区值的加权（§7.5）。常量列、`distinct_count` 与点原子给出下限：一个值占多少行，排序后仍读多少。基数未知时数字保留，并注明“not calibrated” |
| 回本 | 只有一个定义：重写字节 ÷ 每次查询少读的字节（整行，取漏斗）。少读不足 1% 时没有回本次数 |
| 微创重写 | Iceberg 的 year/month/day/hour 变换用源列上的时间范围表达。脚本无法表达的选择（bucket/truncate、未分区表）按全表重写投射，注明原因；`--auto` 不考虑它们 |
| 方言 | 删除 Trino 与纯 Parquet 的 Spark；错误信息写明替代方言 |
| DuckDB 脚本 | 每个分区目录一条 `COPY … ORDER BY`，`union_by_name`，目录名原样保留，结尾核对行数与列；要求 DuckDB 2.0（更早的版本在多个输出文件之间不保持顺序） |
| Iceberg 脚本 | 快照过期取表属性与 `--retention-hours` 中较长者；特殊名称在 CALL 参数里加反引号；孤儿清理只在分析完整时输出 |
| Lance | R5 按未覆盖的行与字节计，逐索引列出，没有更严重的发现时排在最前；方案只有 `compact_files` + `optimize_indices`，排序、换编码与 Bloom 一律拒绝；脚本先测、再修、再测，写出 `corecut-measured-<dataset_id>.json`（`corecut.lance-measured/v1`） |
| R2 | 已用 ZSTD/GZIP/BROTLI 等强编码而压不动的列不再报告 |
| 规则版本 | `RULES_VERSION = 7` |
| 兼容 | 归档只增列：`dataset_meta.maintenance`，`table_indices.covered_rows/uncovered_rows/uncovered_bytes` |

### 0.23 v8.0：真实的 Lance 表（2026-12-23）

| 主题 | 修订 |
|---|---|
| 查询 | `SELECT a, b WHERE …` 只计所读的列；`take(n)` 是随机位置的 n 行（训练取一批），给出字节与请求数，单独成句 |
| Lance 读取模型 | 条件列整列读；其余列中，定长、非嵌套且窄（本地 < 10 B，云端 < 1000 B）的也整列读，更宽的只按命中行取。假设命中一行，`row_bytes` 是每多命中一行再读的字节。逐行取数按间距合并请求（本地 4 KiB，云端 64 KiB）。无索引的向量检索读整列；有索引时给上限 |
| Blob 列 | 页外的字节计入该列（仅当表只有一个 blob 列时能归属） |
| R5 | 增加“向量列没有索引”：≥ 16 MiB、≥ 32 维；未声明为查询键时最高 Medium。与索引缺口并存时，每次查询代价更高者为主，另一个留在 `detail` |
| 维护脚本 | `CREATE_INDEXES` 为缺索引的向量列建 IVF_PQ，`METRIC` 由用户确认 |
| 未评估 | `unscored`：`unread` / `partial` / `no_queries`。没有已知查询（无查询键也无索引）或只读到一部分的表没有分数，适用于所有格式；发现照常列出。`no_queries` 不影响 `--fail-on` |
| 典型查询 | `overview.typical`：候选键查找、向量前 10、`take(256)` |
| 位置 | `hf://datasets/<owner>/<name>[@revision]/<path>`；`HF_TOKEN` 只发给 huggingface.co，重定向不得降级到 http 或指向内网 |
| 发布门槛 | `tests/real_tables`：固定版本的公开表，预测对照 Lance 自己的计数。扫描 25% 以内，逐行取数 2 倍以内，另容许每次打开表 512 KiB |
| 规则版本 | `RULES_VERSION = 8` |

### 0.24 v9.0：训练读取（2026-12-23）

| 主题 | 修订 |
|---|---|
| 写法 | `take(n)` / `take(n, block)`：n 行，按 block 行一块从随机位置取；适用于所有格式。块从 block 的整数倍开始 |
| Parquet、Iceberg、Delta 模型 | 整组读取所含行落在的行组，按落点取期望；`basis = batches` |
| 判断 | `needed_bytes` 是所含行的字节。读取量超过它的 2 倍且多出 1 MiB 以上为 `bytes`；远端表上请求数超过 max(16, n/4) 为 `requests`；其余为 `good` |
| 修法 | `batch.options`：`blocks`（加载设置，8 起倍增，最多 n/4）、`columns`（只读最大的一列）、`copy`（打乱的副本）。省不到三分之一的不列 |
| 打乱的副本 | `SimPlan.shuffle`，脚本方言 `training`（仅 Lance 与纯 Parquet；拒绝 blob 列和目录分区）。另存为 `*-shuffled`，不改原表，核对内容，前后各测一次。其他查询在副本上不给数字（`shuffled_copy`） |
| Lance 2.3 | 识别 `encodings23.PlanarLayout`；2.1 及以上文件里认不出的页面布局不给数字（`new_encoding`） |
| 典型查询 | 候选键每个值超过 64 字节的不作等值查找；没有已知键的纯 Parquet 表也列出 `take(256)` |
| 限流 | 429 的错误写明服务端要求等待的秒数；Hub 上未设 `HF_TOKEN` 时提示设置 |
| 发布门槛 | `tests/real_tables` 增加成块读取与两张公开 Parquet 表（对照 pyarrow 实际读取的字节） |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.25 v10.0：检查与抢救（2026-12-25）

| 主题 | 修订 |
|---|---|
| 命令 | `corecut check`、`corecut rescue`，MCP `check_table`；适用于 Iceberg、Delta、Lance |
| 写入 | 只写本地：`rescue -o DIR` 把**新表**的元数据写进表之外的空目录；对原表和远端存储仍然没有写路径 |
| 判定 | `intact` / `recoverable` / `rows_lost` / `undecided`。每一行要么由表自己的记录（行数、字节数、序列号）证明，要么不收并计入丢失；证据符合多种答案时为 `undecided`，不写任何文件 |
| 退出码 | `check`：0 完好，6 其余。`rescue`：0 没有丢行，3 有行丢失，6 拒绝 |
| Iceberg | 丢失的 metadata.json 由旧文件和之后提交的 manifest list 补齐；没有版本提示也没有 `--metadata` 时，无法区分丢失与未完成的提交，拒绝。丢失的 manifest list 由父快照的列表与本次提交写的 manifest 重建，须与快照汇总一致。丢失的 manifest 按写入批次匹配文件，文件数、行数、总字节须只有一组解。新表 `gc.enabled=false`，新的 `table-uuid` |
| Delta | 状态取自最近的检查点或带全部文件的 `.crc`；缺失的提交由之后的 `.crc` 证明（文件数与字节数一致才收）。新表以绝对路径引用原文件 |
| Lance | 丢失的 manifest 由事务文件重做（追加、删除、覆盖、更新、建索引）；压缩与稳定行 ID 不重做，拒绝。新表是浅克隆 |
| 删除文件 | 丢失即拒绝（被删的行会回来），`--accept-undeleted` 除外 |
| `scan` | 最后一次提交已丢失时（版本提示、更晚的 manifest list、更晚的 `.crc`）结果为不完整，以 3 退出，警告 `W_NEWEST_VERSION_LOST`，不做孤儿分析 |
| 发布门槛 | `tests/closed_loop/rescue.py`：Spark、pyiceberg、delta-rs、pylance 写的表逐个文件破坏、抢救、逐行比对，并核对原表一个字节没变 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.26 v11.0：找回被删的表（2026-12-26）

| 主题 | 修订 |
|---|---|
| 命令 | `corecut undelete <uri> [-o DIR]`，MCP `find_deleted_files`；适用于 S3、Google Cloud Storage、Azure 上的 Iceberg、Delta、Lance |
| 写入 | 只写本地：`-o DIR` 写 `restore.sh`、请求文件与 `files.tsv`。恢复由用户以自己的权限执行；Corecut 对远端存储仍然没有写路径 |
| 判定 | 把现有文件与存储仍保留的已删文件合成"删除前的表"，在其上运行 §0.25 的诊断；诊断读过或核对过、而现在不在的文件就是要恢复的，不多恢复 |
| 步骤 | S3 旧版本可直接读，一步完成。Google 与 Azure 的软删除文件恢复前不可读：先恢复元数据，再运行一次得到数据文件。Azure 分层命名空间的已删目录整体恢复 |
| 不覆盖 | S3 只移除删除标记（只输出来自 `DeleteMarker` 的版本号）；Google 以 `ifGenerationMatch=0`、Azure 复制以 `If-None-Match: *` 保证不覆盖现有文件 |
| 同址重建 | 版本号更高、却在更低版本的提交写入之前已被删除的日志文件属于旧表，不混入；不能确定时拒绝，要求 `--snapshot` 或 `--metadata` |
| Iceberg | 最新的 metadata.json 已删而更早的还在，或它存在时间过短、同号多份时，无法区分丢失与失败的提交，拒绝并列出候选 |
| 退出码 | 0 可全部恢复或无需恢复（含第一步），3 有文件已彻底删除，6 拒绝 |
| 存储 | 新增 `gs://` 与 `abfss://`（`abfs`、`wasb(s)`、`az`）；自实现请求与登录，仍不引入云 SDK。Azure 不支持尾部 Range，按列表中的大小读取，未知时先从头读一段 |
| 分发 | Release 附 wheel（内含同一份 CLI 二进制）；PyPI 由手动工作流发布 |
| 发布门槛 | `tests/closed_loop/undelete.py`：三种格式 × 三家云（S3 用 moto，Google 与 Azure 用 `clouds.py` 按官方文档模拟），逐个文件、日志、整表删除，执行脚本后逐行比对，并核对现有文件一个字节没变 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.27 v12.0：检查整个仓库（2026-12-26）

| 主题 | 修订 |
|---|---|
| 命令 | 仍是 `corecut check <uri>`，不加新命令与新选项。地址可为含多张表的目录或整个桶，或 Iceberg REST 目录服务的 `…/v1/{prefix}/namespaces[/{namespace}]` |
| 找表 | 目录只列一次，按元数据识别：`_delta_log/`、`_versions/`、`_transactions/`，以及 `metadata/` 下 Iceberg 自己的文件名。Lance 表内的分支（`tree/`）与内部数据集（`_…`）不另算 |
| 判定 | 每张表运行 §0.25 的诊断。判为损坏的重新列一次再判，避免检查期间的提交与清理造成误报 |
| 输出 | 只列损坏与无法检查的表，附下一条命令；`--json` 的 `data` 为 `tables`（每张表的 `uri`、`format`、`state`、`report`、`error`）与 `other_files`。目录本身是一张表时，输出与 v11.0 相同 |
| 退出码 | 6 有表损坏；3 没有损坏但有表无法检查；0 全部完好。没有任何表时仍报错 |
| 目录服务 | 跟随分页与嵌套命名空间；列不出的命名空间算作无法检查，用户指定的那个列不出则报错 |
| 局限 | 日志或元数据全部丢失的表在目录中只剩数据文件，只计入 `other_files` |
| 发布门槛 | `tests/closed_loop/warehouse.py`：三种格式的好表、坏表与无关文件混放于三家云、本地与目录服务，坏表全部找出、好表无一误报，且与单独检查的结论一致 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.28 v13.0：从发现到找回到确认，一路照抄（2026-12-27）

| 主题 | 修订 |
|---|---|
| 命令 | 不加新命令与新选项。`corecut undelete <uri>` 的地址也可为含多张表的目录或整个桶；给了 `--metadata` 或 `--snapshot`、或地址本身有一张表时，与 v12.0 相同 |
| 判定 | 现有文件与已删文件各列一次，逐表运行 §0.26 的找回。不完整的表不用共享列表、单独再判一次，结论与单表命令一致 |
| 脚本 | 所有损坏的表合成一个脚本，同一文件只恢复一次。现状完整、但更新的版本被删的表标为 `set_back`，不进脚本 |
| 整张被删的表 | 元数据一个不剩的表列入 `dropped`（删除时间、文件数、保留期限），**不进脚本**，各附一条单独的命令。被删的目录看不到内容，也列在这里 |
| 下一条命令 | `check`、`undelete`、`rescue` 与 `restore.sh` 都以可直接运行的下一条命令结尾：带上本次的存储选项，输出目录不与已有的冲突。找不回时给出 `rescue` |
| 输出目录 | `-o` 可重用同一地址上次写出的目录（以 `restore.sh` 第二行的地址为准，且目录中没有别的文件），其余非空目录仍拒绝。两步恢复因此是同样的两条命令 |
| `check` | 整张被删的表无从发现，不影响退出码；全部完好时说明这一点，并给出列出它们的命令 |
| 退出码 | `undelete` 查多张表时：6 有表无法判定；3 有表不能完整找回或读不了；其余 0 |
| `--json` | 多张表时 `data` 为 `store_keeps_deleted`、`tables`（`uri`、`set_back`、`undelete`、`error`）、`dropped`、`restore_count`、`restore_bytes`、`written`；单表不变 |
| 门面 | `corecut --help` 按“修表”“减少读取”分组；README 缩为一页，其余原样移到 `docs/guide.md` |
| 局限 | 目录服务的命名空间不能一次找回，`check` 为每张表给出命令；S3 需要 `s3:ListBucketVersions` |
| 发布门槛 | `tests/closed_loop/warehouse.py` 增加：六种存储设置下，从 `check` 起只运行屏幕给出的命令，损坏的表逐行复原，整张被删的表不选就不恢复 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.29 v13.1：没查过就不说完好（2026-12-29）

| 主题 | 修订 |
|---|---|
| 别处的文件 | 表的元数据指向另一个桶（S3、Google Cloud、Azure、Hugging Face）时，`check`、`undelete`、`rescue` 用同样的存储选项与登录到那里核对，元数据文件也一样。元数据里指向本机或任意网站的地址**不跟随**：地址由写表的人决定 |
| 新判定 | `state` 增加 `unchecked`：没有已知缺失，但有文件没能核对（无权限、不跟随的地址）。退出码 3；查多张表时计入“未检查”，不计入“完好”。此前这种表被报为 `intact` |
| `--json` | 报告增加 `unchecked`（没能核对的文件数）与 `elsewhere`（缺文件的其他存储）；多张表的 `undelete` 每张表增加 `unchecked` |
| `undelete` | 仍只在表自己的桶里找已删文件；缺的文件在别的桶时说明是哪个 |
| `rescue` | 云上的表，屏幕给出的命令带 `--location <原地址>-rescued`；`--location` 处已有文件则拒绝。写完后依次给出复制（`aws`、`gcloud`、`az`）、检查与打开的命令；Delta 表注明 delta-rs 读不了（它不支持表目录以外的绝对路径） |
| 绕圈 | 整仓 `undelete` 没有可恢复的文件时，不再指回 `check`，而是指向各表下面的 `rescue` |
| 登录 | 没找到登录信息而被拒绝访问时，错误里说明 |
| 发布门槛 | `tests/closed_loop/warehouse.py` 增加：三种格式的数据放在另一个桶，完好、无法核对、被删三种情形判定正确；三种格式各有一张表丢了文件，只照屏幕命令走到新表就位、`check` 通过，并在 S3 上由 pyiceberg、DuckDB、Lance 逐行读回 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.30 v13.2：每句话都可信（2026-12-29）

| 主题 | 修订 |
|---|---|
| 总数核对 | 读到的文件数、字节数、行数与表自己记的不符时，不再报 `intact`。Delta（`.crc`）报损坏；Iceberg 先看上一个快照是否已有同样的差额（写入方算错会一直带下去，视为完好），否则为 `undecided`，屏幕写 `NOT SETTLED`。少了文件时可用 `--accept-loss` 继续 |
| 再看一遍 | 下“损坏”结论前重新列出元数据目录；有变化就重新判断，最多 6 次。元数据在一分钟内写过的，再等一秒看一次。目录不变才下结论。整仓检查不再把坏表的整个目录列第二遍 |
| Delta 丢失的提交 | 后面的提交删除过、又没有任何提交添加过的文件，算作丢失的提交所加。丢失的提交没有留下任何文件痕迹时拒绝，不再当作“什么也没改”（`--accept-loss` 可接受，并在说明里写明）。只存成列的统计信息（`stats_parsed`）带入新表。删除向量文件按“偏移 + 长度 + 8”核对 |
| Iceberg 重建清单 | 清单列表里的 `min_sequence_number` 小于提交序号时：只有一个文件则用它，多个且有删除文件则拒绝。`truncate` 字符串分区显示为 `null` 时拒绝（分不清空值与文字） |
| Lance | 救出的分支是独立的数据集；重做的覆盖写按新文件的格式记录；没有记录大小的数据文件与删除文件按文件尾核对；重做之后还有剩余事务时拒绝 |
| 大表 | Delta 的状态改为紧凑记录，检查时不留动作原文；内存约为原来的五分之一 |
| 屏幕 | 终端上超过一秒时显示已读多少（只写到标准错误的终端，不影响输出与 `--json`）。给了表内部的地址时指出上一层；不保留已删文件的存储上，`undelete` 给出 `rescue` 命令；Delta 脚本说明 `VACUUM` 只删多久以前的文件 |
| 桌面应用 | 冻结：不加新功能，只管“让表读得更少”；与命令行一起发布 |
| 发布门槛 | `tests/closed_loop/rescue.py` 增加：每张表随机删、截断一到五个文件（含按记录边界截断），读回逐行对照；三种格式边写边查，一次也不许报损坏 |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.31 v13.3：难条件下也判得准（2026-12-31）

| 主题 | 修订 |
|---|---|
| 边写边查 | 每次起疑都各自等：像是有提交没写完时最多三秒，其他一秒，共看最多 12 次。疑似没写完的提交后来写完、又有新的在途时，说明写入方还在，改为判断最近一个完整的版本。读文件时它正好变短（416）视为正在重写，重新列目录再看 |
| Lance 丢失的删除文件 | 事务文件里留有删除条件时，`rescue --accept-undeleted` 另写 `delete-again.py`。只用已提交的删除（版本里的删除文件与它相同，或现存清单引用它），且条件所看的列此后没有重写。脚本由 Lance 逐片段计数，与记录的删除行数相同才删：已提交的删除不会留下符合条件的行，所以数目相同就是同一批行。Corecut 自己不解码 Lance 数据 |
| Delta 丢失的提交 | 无法证明时仍拒绝，另在 `notes` 里列出没有提交提到的文件、行数，以及是否写于丢失的提交前后，最多 5 个 |
| 考卷 | `docs/exam.md`：题目、结果，以及不如或不强于 AI 的地方。`exam.py` 出题与判卷，任何工具都能考；`live.py` 边写边查并随机杀进程，在磁盘与本地 S3 上各跑一遍 |
| 桌面应用 | Native Shell 0.12；输入框关闭系统的自动更正；“文件”菜单的“关闭”改为“关闭数据集” |
| 发布门槛 | 增加 `live.py`（三种格式，两种存储）与 `exam.py`（48 张表、一百万个文件） |
| 规则版本 | 不变，`RULES_VERSION = 8` |

### 0.32 v13.3.1：加固抢救、仿真精度与只读 MCP（2027-01-02）

| 主题 | 修订 |
|---|---|
| `check` 与 `rescue` | Delta 日志回放先在断点处用薄 `.crc` 补齐，再按序重放后续提交（避免新提交的 schema/protocol 被旧 `.crc` 覆盖）；可选字段 `domainMetadata` 缺失不再拒读；`version.crc` 存在且文件计数吻合时，对空截断或缺失删除向量仍判可疑而非无声通过。Lance 抢救丢弃覆盖到丢失或 `--accept-undeleted` 片段的索引，不可达外部索引计入 `unchecked`。Iceberg v3 `Part::New` 缺 `first_row_id` 时写 `status = 1 (ADDED)` 并推进 `next-row-id`。已列出的文件遇 `AccessDenied` 记为 `Unchecked` 而非 `Missing`。`abroad` 对 `az`/`azure` 大小写无关拒绝 |
| `undelete` 与云端探测 | `restore.sh` 将 HTTP `409` 与 `412` 均视为幂等已存在并移除 `--retry-all-errors`；S3 `ListObjectVersions` 省略空 `version-id-marker=`；Hugging Face 读取器遵循 `--no-sign` / `anonymous` |
| 安全与归档边界 | `scripts.rs` 对归档内 `chunks.codec` 施加白名单防 SQL 注入；归档解码在触达进程级 interner 前校验符号长度与批内去重基数上限；macOS wheel 固定 `MACOSX_DEPLOYMENT_TARGET=11.0` 并校验 `minos` |
| 仿真、证明与格式精度 | `auto_plan` 移除基于全表 R3 `file_ids` 的 `pointed_share` 短路，使分区表 R3 仍能推荐局部重写；`Replay::narrow` 在 manifest/stats-first 模型文件上计入 `FieldRow::extra_bytes`；`table_codec` 改按未压缩字节加权并与仿真/抽样/局部重写统一缺省目标 codec；Lance 新建向量索引计入 `2×` 列字节成本；Lance Blob v2 在计划阶段拒绝 shuffled copy；`prove` 窄列查询按所选列总字节缩放容差；Delta 空串分区值按协议解码为 `null`、消除 `arrow_json` $O(N^2)$ 偏移复制、Liquid Clustering 替换丢列时写注释提示；Iceberg 非 `identity` 同名分区不再误剪枝 |
| 只读 MCP | 保持严格只读、不新增工具：`INSTRUCTIONS` 补全 Delta Lake / `check_table` / `find_deleted_files`；`table_arg` 接入 `catalog::locate`（前后校验公网与允许根目录，且不向 Agent 指定主机透传 `CORECUT_CATALOG_TOKEN`）；`archive::open` 移至 `spawn_blocking` |
| 构建与测试 | 合并 34 个 `corecut-core` 集成测试为 `tests/all`（保留 `manifest_first` 与 `scale` 独立）及 8 个无状态 `corecut-gui` bridge/locale 测试为 `tests/bridge`，调试期 `corecut-core` 产物由 48 GB 降至 3.9 GB |
| 规则版本 | 不变，`RULES_VERSION = 8` |

---

## 1. 产品定义

- **名称**：应用名 `Corecut`；仓库、CLI 命令、快照扩展名均为小写 `corecut`。
- **定位**：本地优先的列式数据 / 数据湖物理显微镜与重排推演台。支持 Parquet（v1/v2 页格式）、Apache Iceberg（format-version 1/2/3）、Lance（文件格式 v1、v2.0–2.2+；表格式 manifest）。
- **核心承诺**：
  - 对远端存储**严格只读**：代码中不存在任何对存储的 PUT / POST(写) / DELETE 请求路径（唯一的 PUT 是向固定的 IMDSv2 地址取会话令牌；唯一的 POST 是向 STS 发 `AssumeRoleWithWebIdentity`，令牌放在表单体里）。
  - **默认不泄露业务明文**：MCP 不返回任何原始统计值（min/max、坐标轴跨度）或行数据（分区值只以数据集自己的路径与标签出现）；CLI 与 GUI 只显示截断后的统计值。
  - 无常驻守护进程、无外部数据库服务、无遥测外联。
- **非目标（v1.1 明确不做）**：Hive/Glue Catalog 接入（v2.6 起支持 Iceberg REST catalog 的表地址，只解析位置，见 §0.16；其余通过 `--metadata` 显式指定元数据文件）；Delta Lake / Hudi 解析（只做识别与告警）；GCS / Azure 原生协议（S3 兼容端点可用）；任何对远端的写入；对原表的修改（v10.0 起 `rescue` 只在本地另写一张新表的元数据，见 §0.25）。

---

## 2. Workspace 与依赖规则

```
corecut/
├─ crates/corecut-proto   # Lance prost 消息（手写派生）
├─ crates/corecut-core    # 探测、模型、规则、模拟器、归档、SQL 沙盒
├─ crates/corecut-cli     # CLI + MCP stdio server（bin: corecut）
├─ crates/corecut-gui     # Native Shell 桌面工作台（Rust + TSX）
├─ tests/fixtures/        # 外部真值样本（见 §9.1）
└─ xtask/                 # 语料生成、打包、依赖审计
```

### 2.1 依赖规则

| 规则 | 约束 | CI 校验方式 |
|---|---|---|
| D1 | `corecut-proto` 只依赖 `prost`、`bytes`；不依赖 `lance*`、`prost-build`、`protoc` | `cargo tree -p corecut-proto` 白名单 |
| D2 | `corecut-core` 的依赖树中不得出现 `nsh-*`、`gtk*`、`winit`、`gpui`、`wgpu` | `xtask deps-audit` 对 `cargo tree -p corecut-core -e normal` 做模式匹配 |
| D3 | `corecut-core` 不依赖 `aws-sdk-*`、`object_store`、`opendal` 及其他带写删接口的存储 SDK | 同上 |
| D4 | `parquet` 设 `default-features = false`：M1 的 core 不启用任何 feature（只做 Thrift 元数据解码）；M2 起为归档读写启用 `arrow`、`zstd`。snap/brotli/lz4/flate2 始终禁用（apache-avro 自带的 snappy 用于 Iceberg 清单，不在此限） | `scripts/deps-audit.sh`（`cargo tree -e normal,features`） |
| D5 | `duckdb` 启用 `bundled`、`appender-arrow`；禁止 `extensions-full` | 同上 |
| D6 | `corecut-cli` 只依赖 `corecut-core`（和通用 crate），不依赖 GUI | `cargo build -p corecut-cli` 在未安装 GTK 的 runner 上执行 |
| D7 | MSRV：proto/core/cli 为 **1.90**（`roaring` 0.12 要求 1.90）；gui 为 **1.97**（跟随 nsh） | CI 矩阵含 MSRV 任务 |

### 2.2 Native Shell 版本策略

- 依赖写成 `nsh-xxx = "0.8"`，提交 `Cargo.lock`。主构建可复现。
- **每日 Canary**：执行 `cargo update -p 'nsh-*'` 后跑 GUI 构建与无头测试；另外用 `cargo info` 检查是否出现更高 0.x 次版本，出现则把 Canary 结果标为需要人工迁移（不自动改约束）。
- 实现前须核实：应用骨架的官方模板（`nsh` 开发 CLI 的发行渠道、`nsh run` / `nsh test` / `nsh add` 的用法）、原生菜单、一体化标题栏、文件拖放、深浅色主题的 API。若某项能力 0.8 尚不提供，在 PR 中说明并给出替代，不得静默删减。

---

## 3. 探测层（`corecut-core::probe`）

### 3.1 URI 解析

- 判定顺序：`s3://bucket/prefix` → `gs://` → `abfss://` 等 Azure 地址 → `https://`（仅单对象，无 LIST） → `file://` → 其余一律按本地路径处理。
- Windows 盘符（`C:\x`、`C:/x`）、UNC（`\\server\share`）、`\\?\` 前缀**不得**进入 `Url::parse`；用 `std::path` 判定绝对路径后再转为内部 `Location::Local(PathBuf)`。
- S3 配置来源：环境变量（`AWS_ACCESS_KEY_ID` 等）→ web identity（`AWS_WEB_IDENTITY_TOKEN_FILE` + `AWS_ROLE_ARN`，可选 `AWS_ROLE_SESSION_NAME`，经区域 STS 端点 `AssumeRoleWithWebIdentity`，不签名；`AWS_ENDPOINT_URL_STS` 可覆盖端点）→ `AWS_PROFILE`（或显式 `--profile`）指定的 profile → 容器凭据（ECS；EKS Pod Identity 的 `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` 每次重读，优先于 `AWS_CONTAINER_AUTHORIZATION_TOKEN`）→ IMDSv2。REST catalog 下发的临时凭证在到期前 5 分钟重新获取（catalog 在 `/v1/config` 声明了 `/credentials` 端点就用它，否则重新 `loadTable`）；刷新失败时继续用旧钥匙直到真正过期，30 秒内不重试。profile 先取 credentials 文件 `[name]`、再取 config 文件 `[profile name]` 中的静态密钥；只配置了登录方式（`sso_session` / `sso_start_url` / `role_arn` / `credential_process`）的 profile 调用一次 `aws configure export-credentials --profile <name> --format process`（30 秒超时，按 `Expiration` 缓存），不解析 SSO 私有缓存、除 web identity 外不实现 STS；本机没有 AWS CLI v2 或登录过期时给出一句可操作的错误。region：显式 profile 的 region 优先于 `AWS_REGION` / `AWS_DEFAULT_REGION`，否则环境变量优先。自定义端点用 `--endpoint` 或 `AWS_ENDPOINT_URL`；支持 path-style（`--path-style`）。

### 3.2 只读接口与自适应尾部探针

```rust
#[async_trait]
pub trait RangeReader: Send + Sync {
    async fn get_suffix(&self, key: &ObjKey, n: u64, cx: &ProbeCx) -> Result<SuffixRead>;
    async fn get_range(&self, key: &ObjKey, r: Range<u64>, cx: &ProbeCx) -> Result<Bytes>;
    async fn list_prefix(&self, prefix: &ObjKey, cx: &ProbeCx) -> Result<ListStream>;
}
pub struct SuffixRead { pub bytes: Bytes, pub total_size: u64, pub etag: Option<String> }
```

只有以上三个方法。S3 实现只构造 `GET`（对象读取、`ListObjectsV2`）请求；`clippy.toml` 用 `disallowed-methods` 禁止 `reqwest::Client::{put, delete, patch}` 和 `Method::{PUT, DELETE, PATCH, POST}` 的直接使用。

**首发请求**（不发 `HEAD`）：

1. 发 `GET Range: bytes=-W`（$W_0 = 32\,\text{KiB}$）。
2. 返回 `206`：从 `Content-Range: bytes a-b/total` 取 `total_size`；若 `total_size ≤ W`，响应体就是整个文件。
3. 返回 `416` 且 `Content-Range: bytes */0`：记为 `zero_byte`，跳过并计入遥测。
4. 返回 `416` 但对象非空（部分 S3 兼容存储不接受超长后缀）：若 LIST 已给出 `size`，改发闭区间 `bytes=(size-W')-(size-1)`（$W' = \min(W, size)$）；否则记录 `E_RANGE_UNSUPPORTED`。
5. 返回 `200`（服务端忽略 Range）：读取不超过 `W` 字节后**立即丢弃连接**，标记该端点 `range_ignored = true`；后续该端点的对象必须先有 LIST `size` 才发闭区间请求，若再次回 200 则以 `E_RANGE_IGNORED` 中止扫描。不得出现整文件下载。
6. 空对象回 `200` 空体：等同于第 3 条。

**缺口补读**：格式解析器从尾部字节得出所需元数据总长 `meta_total`。若 `meta_total > len(bytes)`，补发**一次** `Range: bytes=(total - meta_total)-(total - len - 1)`，带 `If-Match: <etag>`；返回 `412` 时以 `E_OBJECT_CHANGED` 记录并重试整个对象一次。

**窗口校准**：取前 32 个已完成对象，计算 `meta_total` 的 p95，后续窗口
$W = \text{clamp}(\text{next\_pow2}(1.25 \cdot p95),\ 16\,\text{KiB},\ 512\,\text{KiB})$。
Lance 文件已知 `file_metadata_size_bytes` 时不使用 $W$，见 §3.3.3。

**并发、重试、预算、取消**：

- AIMD：初始并发 16；每连续 32 次成功 +1，上限 256；遇到 `429`、`503` 或 `SlowDown` 时并发减半（下限 1）。
- 重试：指数退避加全抖动，基数 100 ms，上限 10 s，最多 5 次；遵守 `Retry-After`。
- `ProbeBudget { max_requests, max_wire_bytes }`：**发出请求前**预占额度；额度不足时不发请求，任务以 `E_BUDGET_EXCEEDED` 结束，已获得的结果保留，报告标为 `partial = true`。
- LIST 响应大小无法预知，按实际收到的字节事后计入：一次列举最多超出传输预算一页，此后所有预占都会失败，不会再发出对象请求。
- `CancellationToken`：所有 await 点用 `select!` 监听取消；额度与在途计数用 RAII guard 归还，保证取消后计数归零、任务全部 join。
- `--dry-run`：只 LIST，按对象数和当前窗口估算请求数与传输字节，不读对象内容。

**本地文件**：用 `pread`（Windows 用 `seek_read`）实现同一个 trait，遥测口径与远端一致（请求次数 = 读调用次数）。

**脱敏**（写入日志、错误、归档、导出脚本前统一经过 `redact::scrub`）：

- 去掉 URL 查询串中的 `X-Amz-*`、`Signature`、`sig`、`token` 等参数，以及 userinfo（`user:pass@`）。
- 去掉 `Authorization`、`x-amz-security-token`、`Cookie` 头。
- 用正则匹配 AKIA/ASIA 开头的访问键、40 位 base64 密钥、JWT，替换为 `«redacted»`。

### 3.3 格式解析

#### 3.3.1 Parquet

- 解析尾部 8 字节 `[footer_len: u32 LE][magic]`，`meta_total = footer_len + 8`。
- `PAR1`：用 `ParquetMetaDataReader::decode_metadata` 解码。若 `FileMetaData.encryption_algorithm` 存在（明文 Footer 加密模式），记为 `encryption = plaintext_footer`，列块统计中加密列的统计视为不可用。
- `PARE`：加密 Footer。只记录 `encryption = encrypted_footer`、文件大小、Footer 大小，跳过列块。
- 提取：行组（行数、字节、排序列）、列块（各类大小、`encodings`、`encoding_stats`、codec、`statistics`、`bloom_filter_offset/length`、`column_index_offset/length`、`offset_index_offset/length`）。
- `inspect --file-id` 单文件深挖：把所有 ColumnIndex 与 OffsetIndex 区间合并成**一个**覆盖区间发一次 Range，交给 `ParquetMetaDataPushDecoder::push_ranges` + `try_decode_page_index` 解码。
- 目录视角：数据集 = 前缀下所有 `*.parquet`（排除 `_` 和 `.` 开头的文件）。Hive 分区路径 `k=v/` 解析为分区列。若发现 `_delta_log/` 或 `.hoodie/`，在 `warnings` 写入 `W_FOREIGN_TABLE_FORMAT`，并**禁用 R8/R9**（孤儿判定）。

#### 3.3.2 Apache Iceberg（format-version 1/2/3）

**定位元数据**（按顺序尝试，所用策略写进 `dataset_meta.metadata_resolution`）：

1. `--metadata <uri>` 显式指定。
2. `metadata/version-hint.text` → `metadata/v{N}.metadata.json[.gz]`。
3. 列出 `metadata/*.metadata.json[.gz]`，逐个读取后取 `last-sequence-number` 最大者（并列时取 `last-updated-ms` 最大者）。此策略附带 `W_METADATA_HEURISTIC` 告警。

**解析**：`schemas`、`current-schema-id`、`sort-orders`、`partition-specs`、`snapshots`、`refs`（branch/tag 及其保留策略）、`statistics`、`partition-statistics`。

**Avro**：manifest-list → manifest。按 `content` 区分 `DATA(0)`、`POSITION_DELETES(1)`、`EQUALITY_DELETES(2)`。v3 中 `file_format = PUFFIN` 且带 `referenced_data_file`、`content_offset`、`content_size_in_bytes` 的删除文件识别为**删除向量**，记入 `files.kind = deletion_vector`，只从 manifest 取大小，不读 Puffin。v3 的行血缘字段（`first-row-id` 等）记入元数据。未知字段类型（如 variant、geometry）标记为 `keycodec_unsupported`，不参与重叠分析。

**可达性**（R8/R9 的依据）：

- `active`：当前快照及所有 branch/tag 头可达的文件。
- `historical_only`：只被保留中的历史快照可达。
- `unreferenced_orphan`：在表 `location` 前缀 LIST 结果中，却不被任何快照、manifest、manifest-list、元数据 JSON、统计文件引用。
- 孤儿判定前提：所有快照的 manifest-list 都可读取。任一读取失败则**整体禁用** `unreferenced_orphan` 判定，并写入 `W_ORPHAN_ANALYSIS_DISABLED`。
- 宽限期：`mtime` 晚于 `now - grace`（默认 72h，`--orphan-grace` 可调）的未引用文件记为 `unreferenced_recent`，不计入孤儿回收量。

活跃数据文件随后并发走 §3.2 的尾部探针。

**路径改写**：`--rewrite-prefix FROM=TO`（可多次）在解析元数据中的绝对路径前先做前缀替换，用于被复制或迁移过的表（备份桶、`s3a://` 与 `s3://` 混用、本地拷贝）。Lance 的 base path 同样适用。

#### 3.3.3 Lance

**文件尾部**：末尾 8 字节为 `[major u16 LE][minor u16 LE]["LANC"]`。

- `0.1` / `0.2`（v1，16 字节尾部）：`[metadata_pos u64][major][minor][magic]`。
- `0.3`（即 v2.0）/ `2.1` / `2.2+`（40 字节 Footer）：`column_meta_start u64, cmo_table_offset u64, gbo_table_offset u64, num_global_buffers u32, num_columns u32, major u16, minor u16, "LANC"`。
- 未知版本记为 `E_LANCE_VERSION_UNSUPPORTED`。

**Manifest**：

- 在 `_versions/` 下识别 V1（`{version}.manifest`）、V2（20 位零填充的 `u64::MAX - version`）、游离版本（`d{version}.manifest`，不视为最新）。存在 `latest_version_hint.json` 时先读它，再用 LIST 校验。
- Manifest 文件尾部 16 字节为 `[manifest_pos u64 LE][major u16][minor u16]["LANC"]`；`manifest_pos` 处是 `u32 LE` 长度前缀 + `Manifest` protobuf；index section 位置由 `Manifest.index_section` 给出。

**单次命中**：对 `DataFile`，若 `file_size_bytes > 0` 且 `file_metadata_size_bytes > 0`，直接发
`Range: bytes=(size - meta)-(size - 1)`，一次取齐全局缓冲区 0、列元数据与 Footer。该字段只是建议值：若解析发现不足，按 §3.2 缺口补读（列元数据一次，全局缓冲区 0 至多再一次），并记 `lance_meta_hint_miss` 遥测。没有提示时同样补读到全局缓冲区 0，以取得每个文件的行数与 schema；缓冲区 0 的偏移越界或无法解码时忽略它，不计入元数据字节。

**字段映射**：

- `DataFile.fields[i]` ↔ `column_indices[i]`；`column_indices = -1` 表示非叶子容器（2.1+），不对应物理列。
- `fields[i] = -2`：墓碑列，其物理页字节计入 `files.tombstoned_bytes`。
- `fields[i] >= 0` 但不在当前 schema 中：同样是死字节，计入 `files.tombstoned_bytes`，字段登记为 `<dropped:{id}>`。pylance 15 的 `drop_columns`（只改元数据）和 `alter_columns` 都会留下这种列，而不会写 `-2`。
- `-3 / -4 / -5`：行血缘隐藏列，`fields.is_system_lineage = true`，不参与列级病灶规则，体积单独汇总。
- `base_id` 指向 `Manifest.base_paths`；无法访问的 base path 触发 §3.3.4 的熔断。

#### 3.3.4 Lance 特性位策略

只认白名单。`reader_feature_flags` 或 `writer_feature_flags` 中出现白名单外的位时，**整个数据集**禁用 R8/R9，并写入 `W_LANCE_UNKNOWN_FEATURE{bits}`；其余物理指标照常输出。

| 位 | 名称 | Corecut 处理 |
|---|---|---|
| 0 | DELETION_FILES | 支持：删除文件计入 R6 |
| 1 | STABLE_ROW_IDS | 支持 |
| 2 | USE_V2_FORMAT_DEPRECATED | 支持 |
| 3 | TABLE_CONFIG | 支持 |
| 4 | BASE_PATHS | 支持；任一 base path 无法 LIST 时禁用 R9 |
| 5 | DISABLE_TRANSACTION_FILE | 支持（影响 `_transactions/` 孤儿判定） |
| 6 | UNSTABLE_DATA_OVERLAY_FILES | 熔断 R8/R9，并告警「overlay 文件未遍历」 |
| 7 | COVERED_INDEX_METADATA | 支持 |
| 8 | MIXED_DATA_FILE_VERSIONS | 支持（逐文件按自身版本解析） |
| 9 | FRAG_REUSE_WITH_STABLE_ROW_IDS | 熔断 R9 |
| 10 | FRAGMENT_REUSE_INDEX | 熔断 R9 |
| 11 | SPILLED_ROW_LINEAGE | 支持（血缘列体积来自数据文件） |
| 12 | FRAGMENT_TREE | 上游预留、读写端均拒绝 → 熔断 R8/R9 |
| 13 | INDEPENDENT_COVERING_FIELDS | 支持（只读索引元数据） |
| 14 | MANAGED_BLOBS | 熔断 R9（blob 存储位置未遍历） |
| 15 | NON_REUSABLE_FIELD_IDS | 支持 |
| 16 | ZONE_WRITE_SEEDS | 支持 |
| 17 | OBJECT_METADATA | 支持 |
| 18 | ROW_ADDR_INDICES | 支持 |
| 19 | INLINE_DELETIONS | 支持：内联删除计入 R6 |
| 20 | LOCAL_FRAGMENT_ALIASES | 熔断 R9 |
| 21 | DELETION_FILE_PATHS | 支持：按显式路径解析删除文件 |
| 22 | BTREE_KEY_LAYOUT | 支持 |
| ≥23 | 未知 | 熔断 R8/R9 |

实现时须对照最新 `lance-table` 的 `feature_flags.rs` 刷新此表；新增位默认归入「熔断」。

---

## 4. 统一物理模型（7 张表，6.0 起另有可选的 `chunk_pages`）

每张表都带 `dataset_id`。以下 `*_bytes` 一律为 `u64`。

| 表 | 主键 | 关键列 |
|---|---|---|
| `dataset_meta` | dataset_id | format, format_version, location(脱敏), metadata_resolution, scanned_at, probe_* 遥测, feature_flags, warnings(JSON) |
| `snapshots` | (dataset_id, snapshot_id) | parent_id, sequence_number, timestamp_ms, operation, is_current, refs[], retained |
| `fields` | (dataset_id, field_id) | name, path, physical_type, logical_type, is_system_lineage, is_tombstoned, keycodec_kind |
| `fragments` | (dataset_id, fragment_id) | partition(JSON), row_count, deleted_rows, has_index_coverage |
| `files` | (dataset_id, file_id) | fragment_id, path(脱敏), kind(`data`/`position_delete`/`equality_delete`/`deletion_vector`/`lance_deletion`/`manifest`/`metadata`/`index`/`other`), reachability(`active`/`historical_only`/`unreferenced_orphan`/`unreferenced_recent`/`unknown`), size_bytes, meta_bytes, row_count, mtime, writer(created_by), encryption, tombstoned_bytes |
| `chunks` | (dataset_id, file_id, unit_ordinal, field_id) | unit = 行组 / Lance 列页组；compressed_bytes, uncompressed_bytes, codec, encodings, data_page_plain_ratio(可空), dict_present, null_count, distinct_count(可空), min_sort_key, max_sort_key, min_display, max_display, has_bloom, has_page_index |
| `table_indices` | (dataset_id, index_id) | name, kind, fields, covered_fragments, uncovered_fragments, size_bytes |
| `chunk_pages`（6.0，可选） | (dataset_id, file_id, unit_ordinal, field_id) | 只给扫描时已知的查询键列块（声明的键、表自己的键、文件的首个 `sorting_columns`），且只在读了 footer 的文件上：pages（数据页数）、point_share（点查选中该行组后要读的该列块字节比例，见 §7.5）。没有页统计时不写这张表，旧版本 Corecut 校验其摘要后忽略它，新版本读旧归档时视为空 |

### 4.1 keycodec

输出可按字节比较的 `Vec<u8>`，前置 1 字节类型标签。

- 有符号整数：大端序 + 符号位取反。
- 无符号整数：大端序。
- IEEE-754 浮点：`-0.0` 规范化为 `+0.0`；`NaN` 不产生键（该端点视为缺失）；正数翻转符号位，负数全部取反。
- 定点数：按 scale 对齐到列内统一 scale，转为 i128 后按有符号整数编码。
- 时间戳/日期：统一换算为 UTC 微秒的 i64（INT96 先转换）。
- UTF-8 / 二进制：取前 32 字节原样保存。若被截断，`max` 键在末尾追加 `0xFF`，保证区间仍包含真实值。
- 布尔：0/1。

距离近似：重叠计算需要「区间长度」。同一列内所有区间共享一个单调保序的映射，按端点键的类型选择：

- **Decimal**（标签 `0x05`，16 字节）：把 16 字节按大端 `u128` 读出，减去该列最小端点后转 `f64`。符号位翻转后的编码在 `0x7fff…` 与 `0x8000…` 之间连续，跨零的正负值保持真实距离。
- **字符串 / 二进制**（标签 `0x07`）：端点键去重排序后，相邻两键的间距按它们**自己的**公共前缀之后 8 字节的差值、乘以 $256^{-	ext{lcp}}$ 计（8 字节内相同时记为下一字节的 1 个单位）。若最大间距与最小间距之比超过 $2^{44}$（一个空串或孤立的 `http://` 前缀与一批长 URL 并存），按水位线截平最宽的间距，使最小间距仍可分辨。不同的端点键因此总有不同坐标，不会因为一个离群端点整列塌缩。
- **其他类型**（至多 8 字节）：求全列端点键（去掉标签）的最长公共前缀 `lcp`，取其后 8 字节（不足补 0）按大端 `u64` 作为坐标，减去该列最小坐标后转 `f64`。

只有全列端点键完全相同时才退化为单点。这是近似值，报告中必须注明。

Parquet 的 Decimal 列若在不同文件中 scale 不同，扫描结束时按该字段的最大 scale 重标定排序键；重标定溢出 `i128` 的边界丢弃（计入 `unknown_bytes`），不产出错序键。

### 4.2 统计值显示与脱敏

- `min_display` / `max_display`：`safe` 模式（默认）下字符串截断为 16 个字符加 `…`，二进制只显示长度。
- `--redact`：先计算每列所有端点的**稠密秩**，`min_sort_key` / `max_sort_key` 改为秩编码，`*_display` 置空。路径、列名、bucket、writer 字符串替换为 `blake3(salt ‖ value)` 前 16 个 hex。盐来自 `--redact-salt-file`，未提供则随机生成且不落盘。
- MCP 会话永远不注册 `*_display` 列（见 §7.3）。

---

## 5. 指标的精确定义

记列 $j$ 有区间集合 $I = \{(l_i, h_i, b_i, r_i)\}$：端点坐标、压缩字节、行数。忽略统计缺失的区间，并把它们的字节计入 `unknown_bytes`。

### 5.1 扫描线

把所有端点排序得到 $x_0 < x_1 < \dots < x_K$。

- **开区间段**：$s_k = [x_k, x_{k+1})$，长度 $\ell_k$。
- **点原子**：对每个 $l_i = h_i$ 的区间，在该坐标建一个原子。

每个段（或原子）$s$ 的统计量：

- 行质量：$m_s = \sum_{i \ni s} r_i \cdot \dfrac{\ell_s}{h_i - l_i}$。若 $h_i = l_i$，该区间的全部行质量 $r_i$ 归入其原子。
- 覆盖字节：$B_s = \sum_{i \ni s} b_i$。
- 深度：$d_s = |\{i \ni s\}|$。

令 $M = \sum_s m_s$，$B = \sum_i b_i$。

- **平均重叠深度**：$\bar d_j = \sum_s \dfrac{m_s}{M} d_s$。
- **期望字节扫描比**：$\mathrm{EBSF}_j = \sum_s \dfrac{m_s}{M} \cdot \dfrac{B_s}{B}$。含义：对一次从数据分布中随机取值的等值谓词，按 zone map 需要扫描的列字节比例。完全有序且无重叠时 $\approx 1/N$，完全乱序时 $\to 1$。
- **边界情形**：$|I| = 0$ 时两者皆为 `null`；$M = 0$ 时 $\bar d = 1$、$\mathrm{EBSF} = 1$。

复杂度为 $O(M \log M)$，使用差分数组 + 排序。

`distinct_endpoints` 按原始端点键（`min_sort_key` / `max_sort_key`）去重计数，不按坐标。

**分区内指标**：数据集的分区（`fragments.partition`；Parquet 取 Hive 目录 `k=v/…`，Iceberg 取分区值）有 ≥ 2 个不同取值时，把列块按所属分区分组，每组在自己的数轴上计算 $\mathrm{EBSF}_p$、$\bar d_p$，再按各组有边界的行数 $r_p$ 加权：

$$\mathrm{EBSF}^{P} = \sum_p \frac{r_p}{R}\,\mathrm{EBSF}_p,\qquad \bar d^{P} = \sum_p \frac{r_p}{R}\,\bar d_p,\qquad \mathrm{ideal}^{P} = \sum_p \frac{r_p}{R}\cdot\frac{1}{N_p}$$

含义：带分区过滤的等值查询需要扫描的分区内字节比例。`ideal` 为每个分区完全有序时的值。报告同时给出全局 EBSF 与分区内 EBSF（`columns[].intra`）。

### 5.2 Overlap Skyline

- 输入：桶数 $n$（默认 256，范围 [16, 4096]）。
- 桶边界在 $[x_0, x_K]$ 上均分；第 $k$ 个桶的值为与之相交的段/原子的加权平均深度（按 $m_s$ 与重叠长度加权）。
- 输出 `Vec<f32>`，长度恒为 $n$，所有值有限且 $\ge 0$。
- 空列输出全 0，并带 `empty = true`。
- $x_0 = x_K$（单值列）时，全部桶取该原子的深度，并带 `degenerate = true`。

### 5.3 健康分

$$\text{score} = \operatorname{round}\Big(100 \cdot \prod_{r \in R1..R9} \big(1 - \min(w_r \cdot x_r,\ c_{s(r)})\big)\Big)$$

$x_r \in [0, 1]$ 为该规则的受影响字节占比（定义见 §6 各条），未触发时 $x_r = 0$。$c_{s(r)}$ 为该发现严重度的扣分上限（7.0 起），即严重度分档的上界：LOW 0.03、MEDIUM 0.10、HIGH 0.20、CRITICAL 不设上限。因此按绝对字节量被压低严重度的发现，扣分同步变小：全部发现都是 LOW 的表不会低于 76 分。

**未评估**（7.0 起）：没有读到任何可用存储单元（有活跃数据文件，但页脚全部不可读），或扫描不完整且没有得到任何活跃数据文件（如清单列表不可读）时，不给健康分：`assessed = false`，`health_score` 固定为 0 且无意义，文本与报告显示“未评估”。真正的空表正常评估。

只读到页脚抽样的大表（`W_FOOTER_SAMPLE`），键列“一次查找读多少”按文件级区间（清单给出的全部文件上下界）计算，再乘以抽样文件内部行组的读取比例；清单没有该列上下界时，由抽样文件推算到全部文件。

权重：

| R1 | R2 | R3 | R4 | R5 | R6 | R7 | R8 | R9 |
|---|---|---|---|---|---|---|---|---|
| 0.30 | 0.20 | 0.40 | 0.30 | 0.10 | 0.30 | 0.20 | 0.15 | 0.25 |

### 5.4 比例、成本与回本次数

- JSON 中比例一律为 6 位小数的**定点字符串**（如 `"0.031250"`），字节为整数。
- **成本**：只有传入 `--price-profile <toml>` 时才计算。配置项为 `storage_per_gib_month`、`get_per_1k`、`list_per_1k`、`currency`。计算用十进制定点（`rust_decimal`），输出字符串。未传时所有金额字段为 `null`。
- **回本次数**：

  $$\text{payback} = \left\lceil \frac{\text{rewrite\_bytes}}{\max(\epsilon,\ \text{scan}_{base} - \text{scan}_{opt})} \right\rceil$$

  其中 $\text{rewrite\_bytes}$ = 重排需读取字节 + 写出字节；$\text{scan}$ = 目标排序首列上等值谓词的期望扫描字节，即 $\mathrm{EBSF} \cdot \text{列字节} + \text{元数据字节}$。若 $\text{scan}_{base} \le \text{scan}_{opt}$，回本次数输出 `null` 并给出原因。

### 5.5 作用域（Scope）

切片保留作用域内的活跃数据文件、它们的 fragment、挂在这些 fragment 上的活跃删除文件与列块，丢弃其余文件（历史、孤儿、元数据），然后用归档的 `RuleConfig` 重新评估。探测计数归整次扫描，切片中清零。

- `Partition(json)`：`fragments.partition` 等于该值的文件。CLI 写法 `partition=k=v/k=v`（值按字符串）或 `partition={json}`。
- `Writer(s)`：`files.writer` 等于 s（无写入端记为 `<unknown>`）。
- `RecentHours(h)`：修改时间不早于「最新数据文件修改时间 − h 小时」的文件；没有修改时间时报错。
- `Dirty`：某条已触发规则指向的文件：R1 该文件有数据页 PLAIN 占比 ≥ 阈值的列块；R2 该文件有未压缩或压缩比低于阈值的列块；R3 在被判定列上，与同分区其他列块区间重叠；≥ 2 个分区时，某分区单独切片触发的 R1–R4、R6、R7 同样计入，只标该分区的文件；R4 文件小于 target/4；R5 所在 fragment 无索引覆盖；R6 所在 fragment 删除比例 ≥ 阈值；R7 有死字节。

### 5.6 写入归因与 Fragment 矩阵

- **写入端分组**：按 `files.writer` 分组的活跃数据文件数、字节、占比、行数、存储单元（行组）字节中位数、codec 与编码集合、PLAIN 占比、页索引与 Bloom 覆盖率（按字节）、键列在组内的 EBSF、修改时间范围、脏字节。键列为最大的可排序列。
- **提交**：快照数、操作分布、相邻提交间隔的中位数与 10 分位、任意一小时内的最多提交数；≥ 20 个快照且间隔中位数 < 60 s 记为微提交风暴。时间线最多 48 桶；没有快照时用数据文件修改时间。
- **锁定引用**：非当前快照上的 `refs`，及其比当前快照早多久。有锁定引用时，历史字节全部视为可能被锁定（无法按快照精确归属文件）。
- **矩阵**：每个 fragment 的行数、删除行、删除比例、数据文件、字节、死字节、列数、索引覆盖；每个表级索引覆盖的 fragment 数与比例。最多列出 2000 个 fragment。

### 5.7 范围查询的扫描比例

宽度为值域跨度 $w$ 倍的范围谓词，窗口起点按行质量分布抽取。区间 $i$ 被读取的概率为窗口 $[x, x + W]$ 与 $[l_i, h_i]$ 相交的概率，即 $F(h_i) - F^-(l_i - W)$（$F$ 含该点原子，$F^-$ 不含）。期望读取比例为 $\sum_i \frac{b_i}{B} \big(F(h_i) - F^-(l_i - W)\big)/M$。$w = 0$ 时即 EBSF。

---

## 6. 病灶规则 R1–R9

所有阈值都在 `RuleConfig` 中，可通过 CLI 和 GUI 修改；默认值如下。每条结果均带 `evidence_sql_id`。

| ID | 名称 | 触发条件（默认） | $x_r$ | 防误报 |
|---|---|---|---|---|
| R1 | 字典退化 | 列块存在 `encoding_stats` 且数据页 `PLAIN` 占比 ≥ 0.5，同时该列在其他列块使用字典编码 | 退化列块字节 / 总字节 | 无 `encoding_stats` 时**不判定**（Parquet 1.0 字典页本身就是 PLAIN）；只看数据页 |
| R2 | 未压缩高熵列 | 列字节 ≥ 64 MiB，且 codec = UNCOMPRESSED；或使用弱编码（SNAPPY、LZ4 等）、压缩比 < 1.05，并且换编码可能有收益（有 PLAIN 数据页，或存储字节超过值本身）。随机数据已用 ZSTD 时没有可做的事，不报告 | 命中列字节 / 总字节 | 布尔与 dictionary-only 列豁免 |
| R3 | 乱序重叠（v3.0 起只判查询键，见 §0.17） | 对每个查询键：行组层，未分区 $\mathrm{EBSF}_j > \max(0.25,\ 4/N_j)$ 且 $\bar d_j \ge 2$，≥ 2 个分区时用分区内指标（§5.1）；或文件层（每个文件一个区间，按文件字节加权）$\mathrm{EBSF}^{file}_j > \max(0.25,\ 4 \cdot \mathrm{ideal}^{file}_j)$ 且文件数 ≥ 3 | 最差查询键上的 max(EBSF − 理想) | 豁免：非查询键；布尔列；`distinct_count` ≤ 16 的列；无该统计时，端点去重数 ≤ 16 且少于列块数的列（分区表只看多于一个列块的分区）；`keycodec_unsupported` 列。只在分区之间重叠的有序分区表不触发 |
| R4 | 小文件 / 小行组风暴 | 活跃数据文件数 ≥ 8，中位数 < target/4（target 默认 512 MiB），且文件数 ≥ 4 × Σ分区 ⌈分区字节 / target⌉；或行组中位数 < 16 MiB、行组数 ≥ 32 且 ≥ 4 × Σ文件 ⌈文件列块字节 / 64 MiB⌉ | 小文件字节 / 总字节 | 严重度按合并能减少的文件数封顶（§0.17） |
| R5 | 索引覆盖缺口 | Lance：某个索引（标量与向量分别列出）未覆盖的行 ≥ 5%，严重度看查询在索引之外要扫描的字节；Parquet：被选为排序列 / Bloom 列的列缺少 page index 或 Bloom | 未覆盖片段字节 / 总字节 | 无任何索引时不触发（属于设计选择） |
| R6 | 删除堆积 | 生效的删除行数（位置删除 / DV / Lance 删除）÷ 活跃行数 ≥ 10% | 受影响数据文件字节 / 总字节 | 等值删除（计数是删除键）与悬空删除不计（§0.17） |
| R7 | 墓碑死字节 | Lance `tombstoned_bytes` ≥ 1% 或 ≥ 1 GiB | 墓碑字节 / 总字节 | 血缘列不算墓碑 |
| R8 | 快照保留膨胀 | `historical_only` 字节 ≥ 20% 活跃字节 | historical_only / 总字节 | 被特性位或外部表格式熔断时不判定 |
| R9 | 孤儿文件 | `unreferenced_orphan` 字节 > 0 | orphan / 总字节 | 默认 72h 宽限期；任何可达性证据不完整时禁用 |

---

## 7. 模拟器（`sim`）

### 7.1 第一阶段：零读取推演（GUI 目标 < 30 ms，对应 1 万文件 × 200 列）

输入 `SimPlan { order_by, curve: none|zorder|hilbert, codec, bloom_cols, target_file_mb }`，输出：

- 合并后的文件数、行组数，以及请求数降幅。
- 清理墓碑、删除堆积、`historical_only`、孤儿后释放的字节。
- 排序后的 $\mathrm{EBSF}'$：理想化为按目标列重新切分成 $N'$ 个不重叠区间，取 $1/N'$。多列排序时，第 $k$ 列按前缀列基数衰减（公式写入实现文档并在测试中固定）。
- 估算体积：沿用当前压缩比；codec 变化时使用内置的保守系数表（报告中注明为估算）。

### 7.2 第二阶段：抽样校准（`--sample-mb M`）

1. 分层抽样：按文件大小和排序列区间分位分层，**只读取被选中行组的列块**（Range 读取，计入预算），最多 M MiB。
2. 用 parquet-rs 解码为 Arrow，装入内存 DuckDB；Z-Order / Hilbert 键在 Rust 中计算后作为列注入。
3. 写出两个版本：
   - $P_{base}$：沿用原 codec、行组大小、排序；原表没有字典的列在两个版本里都不用字典，否则 $\gamma$ 会低估排序的收益；
   - $P_{opt}$：用 parquet-rs `ArrowWriter` 按 `ORDER BY` / 曲线键排序，设置目标 codec（例如 `ZSTD(3)`）和按列 Bloom。
4. 按列计算 $\gamma_j = \text{bytes}_{opt,j} / \text{bytes}_{base,j}$，外推到全表；查询扫描削减率由 $P_{opt}$ 的 zone map 重新计算 EBSF。
5. 抽样数据只存在于进程内存，不写盘、不进入 `.corecut`，也不通过 MCP 返回。
6. 每处理一个行组检查一次取消令牌；取消到返回的时间 < 100 ms。

### 7.3 脚本导出（`--emit-sql duckdb|spark|iceberg|lance-maintenance`）

- 标识符按方言转义；字符串字面量按方言转义。
- 位置、凭据、端点一律经过 `redact::scrub`。
- 文件头注释包含：版本、数据集 ID、生成时间、对应的 CLI 复现命令（已脱敏）。
- 方言与格式：Parquet 用 `duckdb`，Iceberg 用 `iceberg`，Delta 用 `spark`（`duckdb` 只读），Lance 用 `lance-maintenance`。
- `duckdb`：每个分区目录单独 `COPY (SELECT … ORDER BY …)`，关闭 hive 分区推断，所以 `month=01` 与 `__HIVE_DEFAULT_PARTITION__` 原样保留；行组行数与投射一致。写到旁边的新目录，不替换任何东西；结尾比较行数与列，并说明先停写入、再整目录替换。
- `lance-maintenance` 输出 Python（pylance 15 起）：对每条查询用 `scan_stats_callback` 记录 `bytes_read` 与 `iops`，运行 `compact_files` 与 `optimize_indices`，再测一次，写 JSON 并打印对比；行数不变才 `cleanup_old_versions`。查询由 `--measure`（MCP `measure`）给出：Lance 过滤表达式或 `vector(列, k)`；不给时每个标量索引列取一个已有值，每个向量索引列取一个已有向量。

### 7.4 微创重写（`--rewrite dirty`）

- 分组：有 ≥ 2 个分区时按分区；否则把脏文件（§5.5）作为一组。
- 每组：多余扫描字节 $= \sum_{k} \max(0, \mathrm{EBSF}_{g,k} - 1/N_{g,k}) \cdot B_{g,k}$（键列 $k$ 为方案首个排序列，否则为 R3 判定的列，再否则为分区内超阈值的列，按 $\mathrm{EBSF} \times$ 字节取前 2 列）；可回收字节 = 按删除比例折算的数据字节 + 死字节；收益 =（多余扫描 + 可回收）/ 组字节。
- 选中有脏文件且收益 > 0 的组，按收益降序。投射以整个快照报告：之前为整表；之后为未动文件加上选中切片的投射（文件、单元、字节逐项相加），重写字节与回收字节只算选中切片。分区内 EBSF 合成为 $I' = I + r\,(e'_{sel} - e_{sel})$（$r$ 为选中行占比），全局 EBSF 按 $I'/I$ 等比缩放。方案没有排序列而选中部分有乱序时（Parquet / Iceberg），自动按键列首列排序。报告选中组、字节占比、消除的多余扫描占比与物化的删除行占比。
- 脚本：DuckDB 按目录、Delta 按分区值、Iceberg 按恒等分区值或（year/month/day/hour 变换）源列上的时间范围 `ts >= TIMESTAMP '… UTC' AND ts < …` 限定。bucket、truncate 等变换与未分区表的脏文件无法用谓词精确表达：投射与脚本都改为全表重写并注明，不会出现“投射微创、脚本全表”。作用域为单个分区时，全表方案同样限定在该分区。

### 7.5 四级裁剪漏斗（`--query point|range:<pct>|point:<col>,range:<col>:<pct>[+partition]`）

对键列（首个排序列，否则最大的可排序列）上的查询，四级比例连乘到活跃字节（重写前）与目标数据字节（重写后）：

1. 全表活跃字节。
2. 分区裁剪：带分区过滤时为 $\sum_p \frac{r_p}{R}\frac{b_p}{B}$；否则为 1。
3. Zone Map：重写前为 §5.7 的比例（带分区过滤时按分区计算后按行加权）；重写后对排序首列取投射的 EBSF：每个分区重写为 $u_p$ 个行组，查找在该分区读 $\max(1/u_p, a)$（$a$ 为一个值占的行比例，由 min = max 的列块、点原子与 `distinct_count` 得出），再按分区字节加权——不带分区过滤时每个分区都要打开（带分区过滤时取分区内的值），范围查询再加 $w$（曲线为 $w^{1/k}$），且不超过重写前。
3b. 页索引（6.0，仅当某个谓词列有跨多页的页统计时出现，`stage = "pages"`）：扫描时对查询键列读取 ColumnIndex 与 OffsetIndex（在已读的文件尾部时不另读，否则合并成尽量少的范围读取，间隔 64 KiB 以内合并，单文件上限 16 MiB），每个列块记页数和 point_share：查找值从该列块的行中抽取（页内均匀），读包含它的每一页（按页字节加权；全空页不读，没有可用界的页总读）。有序的页约为 1/页数，每页都覆盖整个列块时为 1。Zone Map 选中的每个列块再乘 $\min(1, s_c + w_c)$，$s_c$ 为其 point_share，$w_c$ 为范围宽度除以该列块自身跨度（点查为 0）；没有页统计的列块按整行组读。其他列按同样的行读取（由各自的 OffsetIndex 定位）。重写后：按该列排序时页也有序，点查读其行组中的一页，$f'_{3b} = \min(f'_3, \text{spread} + e'/P')$，$P'$ = 重写后每个单元的行数 ÷ 现在多页列块的每页行数（写入方的页大小只能从被分成多页的列块读出；全是单页列块时不出现这一级），按有页统计的字节占比加权；不按该列排序时保持重写前的页裁剪比例。`funnel.predicates` 的 `pages_before`/`pages_after` 给出每列的结果，`assumptions` 写入 `page_index`。
4. Bloom 与索引（仅点查）：存活单元 $S = U \cdot f_2 \cdot f_3$，Bloom 保留持有该值的单元（按值的行比例估计，至少一个）加其余单元的 1%。Lance 标量索引：查找读索引的一页（4,096 项）与命中的行，未覆盖的 fragment 整个扫描。两者各按覆盖率加权后取较小者。重写后标量索引覆盖率为 1（脚本在压缩后运行 `optimize_indices`）。带分区过滤时，重写后的 Zone Map 比例优先取投射的分区内 EBSF。Bloom 作用在 Zone Map 留下的单元上，页裁剪在留下的单元之内，两者相乘。有页索引但扫描时没有读到页统计的列（不是当时已知的查询键）只报告覆盖率。

**多列谓词（6.0）**：`--query point:user_id,range:ts:5[+partition]` 对具名列做 AND 查询；旧写法 `point`、`range:5` 仍指键列，序列化不变（`predicates` 为空时省略）。每列按上面第 3、4 级各算一次：Zone Map 比例 $f_{3,i}$ 连乘（**独立性假设**：元数据里没有列间相关性，漏斗说明与 `assumptions` 中的 `independence` 都写明），且不低于一个单元 $1/(U f_2)$；Bloom 只作用于点查列，存活单元中持有该值的一个单元保留，其余单元以 $\prod_i (1 - 0.99\,b_i)$ 通过（$b_i$ 为该列 Bloom 覆盖率）。`funnel.predicates` 给出每列单独的 Zone Map 比例。

**删除文件读放大（6.0）**：`funnel.deletes` 统计活跃删除文件（位置删除、删除向量、等值删除、Lance 删除文件；悬空和仅被分支引用的不算）随数据一起读的字节：只属于一个数据文件的（含拆散在多个数据文件上的删除向量文件）按查询保留比例 $f_2 f_3 f_4$ 计；等值删除和不属于单个数据文件的位置删除按整个分区计（带分区过滤时为 $f_2$，否则为 1）。全表重写后为 0，微创重写只去掉被重写文件的删除文件。查询读取字节 = 第 4 级 + 删除文件字节；删除文件超过第 4 级的 5% 时漏斗说明会写出。

**自动方案（6.0，`sim --auto`，MCP `simulate_relayout` 的 `auto: true`）**：候选 = 查询键（查询里的列优先，再取 §5.6 的查询键，至多 3 个）各自排序，以及两两组合在脚本引擎支持的曲线上（Iceberg：Z-order；Delta：Z-order，液态聚簇表为 Hilbert；Parquet 不用曲线）× 点查列（多值）加不加 Bloom（仅 Iceberg 脚本能写）× 全表重写；回本最快的一个再试微创重写（发现所指文件和选中部分都不到 90% 字节时才试：微创投射要对选中部分重新评估）。只在 R1 或 R2 已触发时加 ZSTD(3)。键列查询先固定到第一个查询键，所有候选按同一个查询评估。每个候选只跑第一阶段投射（不抽样；键列的列块与混合编码列的字节只读一遍，所有候选共用），读取字节取上述漏斗的“查询读取字节”，回本查询数 = 重写字节 ÷ 每次查询少读的字节。节省不到 1% 的不算；节省达到最好方案一半的候选按回本查询数排序，其余排在后面；同分取改动小的。输出所选方案、前 3 名对比、所选方案的投射与维护脚本，以及查询形状、键来源、排序规则等假设；没有候选能少读时不给方案并说明原因（已经有序、每个分区只剩一个行组、没有查询键）。Lance 只有一个方案：有未索引的行、R4 或 R6 时给出维护脚本，否则说明无需维护（7.0）。

---

## 8. 归档、SQL 沙盒、CLI 与 MCP

### 8.1 `.corecut` 归档

- ZIP，所有条目 `STORED`。条目顺序固定；时间戳固定为 1980-01-01；数据起始位置 64 字节对齐（`zip` crate 的对齐写入接口，实现时核实）。同样的输入必须产出**逐字节相同**的文件。
- 条目：
  - `manifest.json`：`{"schema":"corecut.archive/v1","corecut_version","created_at","dataset_ids","entries":[{path,size,sha256}],"redaction":"safe|redacted","salt_fingerprint"}`
  - `findings.json`
  - `sql/evidence.sql`：每个 `evidence_sql_id` 对应一条查询
  - `tables/{name}.parquet`：ZSTD(3) 压缩
- **打开**：读入整个文件 → 用中央目录定位条目 → 对 `tables/*.parquet` 的切片（`Bytes` 零拷贝视图）用 parquet-rs 逐批解码成数据集的行，不保留解码后的表（6.0 起）。SQL 沙盒打开时从数据集重建各表，分批 `Appender::append_record_batch` 写入**进程私有的内存 DuckDB**，与归档中存的表逐格相同。
- **内存预算**：常驻的行（列块约 170 字节一行）加归档文件大小超过预算（默认 6 GiB，6.0 前为按解码体积计的 2 GiB）时返回 `E_ARCHIVE_TOO_LARGE`。不做临时目录回退（见 §0.4）。
- 原归档文件只以只读方式打开，任意数量的 GUI / CLI / MCP 进程可以并发使用而不会互相加锁。

### 8.2 SQL 沙盒（`sql`、MCP、GUI 证据抽屉共用 `SandboxSession`）

建表完成后依次执行：

```sql
SET autoinstall_known_extensions = false;
SET autoload_known_extensions = false;
SET allow_community_extensions = false;
SET enable_external_access = false;
SET memory_limit = '512MB';
SET threads = 2;
SET max_temp_directory_size = '0B';
SET lock_configuration = true;
```

具体设置名须对照 duckdb 1.20001 绑定的 DuckDB 版本核实。

- 查询超时（默认 10 s）：看门狗线程到时调用 `InterruptHandle::interrupt()`，返回 `E_SQL_TIMEOUT`。
- 只接受单条语句，类型限 `SELECT / WITH / DESCRIBE / SHOW / SUMMARIZE / EXPLAIN`；其余返回 `E_SQL_FORBIDDEN`。这是纵深防御，主防线仍是上面的设置。
- 结果最多 10 000 行，超出时截断并标记。

### 8.3 CLI

```
corecut scan <uri> [-o out.corecut] [--metadata <uri>] [--max-requests N] [--max-transfer-mb M]
             [--dry-run] [--redact] [--redact-salt-file F] [--orphan-grace 72h] [--no-orphans]
             [--endpoint URL] [--path-style] [--rewrite-prefix FROM=TO]... [--price-profile F] [--json]
corecut inspect <in.corecut> [--column <name>] [--file-id <id>] [--skyline-buckets N]
                [--scope <scope>] [--forensics | --matrix | --scopes] [--json]
corecut sim <in.corecut> [--order-by c1,c2] [--curve zorder|hilbert] [--codec zstd:3]
            [--bloom c1,c2] [--target-file-mb N] [--scope <scope>] [--rewrite full|dirty]
            [--query point|range:<pct>|point:<col>,range:<col>:<pct>[+partition]]
            [--auto] [--sample-mb M] [--source <uri>] [--emit-sql <dialect>] [--json]
corecut diff <before.corecut> <after.corecut> [--json]
corecut sql <in.corecut> "<readonly_sql>" [--json] [--timeout 10s]
corecut check <uri> [--metadata <path>] [--rewrite-prefix FROM=TO]... [--json]
corecut rescue <uri> [-o DIR] [--location <uri>] [--metadata <path>] [--snapshot ID]
               [--accept-loss] [--accept-undeleted] [--json]
corecut undelete <uri> [-o DIR] [--metadata <path>] [--snapshot ID] [--json]
corecut mcp [--allow-root <path|uri>]...
```

- `sim --sample-mb` 需要能访问原始数据：默认使用归档中记录的位置，也可用 `--source` 覆盖。
- `diff` 严格按参数顺序取 before 与 after；所有差值定义为 `after - before`。两份归档都脱敏且盐指纹不同时，只做数据集级汇总对比，并给出 `W_DIFF_UNMATCHED_IDENTIFIERS`。
- **退出码**：0 成功；1 运行错误；2 用法错误；3 结果不完整（预算熔断，或有活跃文件、清单不可读）；使用 `--fail-on` 时，没有达到级别的发现但归档不完整或未评估，同样以 3 退出；4 取消；5 SQL 被拒绝；6 存在不低于 `--fail-on` 级别的发现。

**`--json` 信封**：

```json
{
  "schema": "corecut.report/v1",
  "command": "scan",
  "ok": true,
  "partial": false,
  "data": {},
  "probe_telemetry": {"get": 0, "head": 0, "list": 0, "wire_bytes": 0, "retries": 0, "zero_byte_skipped": 0, "range_ignored": false},
  "warnings": [{"code": "W_…", "message": "…"}],
  "error": null
}
```

`error` 为 `{"code":"E_…","message":"…","retryable":bool}`。错误码清单在 `corecut-core::error` 中集中定义，且须与文档同步（CI 校验）。

### 8.4 MCP

- 使用 stdio JSON-RPC，协议版本按实现时的最新稳定版。优先使用官方 Rust SDK `rmcp`，实现时核实其 API；若不合适，手写 JSON-RPC 也可接受。
- 工具：`scan_dataset`、`get_overview_and_findings`、`inspect_forensics`、`inspect_column_physics`、`simulate_relayout`（只做第一阶段；第二阶段需显式传 `sample_mb`）、`diff_snapshots`、`run_evidence_sql`。
- `scan_dataset` 接受 `skip_orphans`（同 CLI `--no-orphans`）、`as_parquet`（同 `--as-parquet`）与 `full_footers`（同 `--full-footers`）；GUI 扫描选项有同样两项。
- `inspect_forensics` 另返回 `heat`：分区 × 时间的小文件热力（`forensics::partition_heat`，与 CLI `inspect --forensics --json` 的 `heat` 相同；少于两个含小文件的分区时为 `null`）。
- `get_overview_and_findings`、`inspect_forensics`、`inspect_column_physics`、`simulate_relayout` 接受 `scope`（同 CLI `--scope`）；`simulate_relayout` 另接受 `rewrite` 与 `query`。
- `scan_dataset` 与 `simulate_relayout` 接受可选的 S3 连接参数 `profile`、`endpoint`、`region`、`path_style`、`anonymous`（`anonymous` 与 `profile` 互斥），与 CLI 的同名选项一致；第二阶段抽样用调用时给出的连接读取原始数据。
- `scan_dataset` 的本地路径必须位于 `--allow-root` 白名单之内；没有配置白名单时只允许扫描远端 URI。
- MCP 的 DuckDB 会话不注册 `min_display`、`max_display`、`min_sort_key`、`max_sort_key` 原值列，只暴露秩与派生指标。工具返回结果中不含任何业务行数据。

---

## 9. GUI（`corecut-gui`）

### 9.1 架构

- 结构：`AppBridge`（Rust）← 纯状态投影 → TSX 视图。TSX 只读取投影后的视图模型（Skyline 坐标、条形图数据都由 Rust 计算），不直接调用 core。
- **世代号保护**：每次探测、列切换、模拟都分配单调递增的 `generation_id` 和新的 `CancellationToken`。只有 `generation_id == current` 的结果允许写入状态，旧任务在发起新任务时被取消。
- 视图模型中所有浮点数在投影时检查有限性，出现非有限值直接 `debug_assert!` 失败；release 构建中替换为 0 并记录告警。

### 9.2 页面

侧边栏按排查顺序排列页面，`Cmd/Ctrl + 1..9` 依可见页面编号：

| 分组 | 页面 | 内容 |
|---|---|---|
| 诊断 | 概要 | 健康分（含解释）、需要处理的问题（前 5 条）、问题集中的分区、最大的列；“导出报告” |
| 诊断 | 发现 | 左侧发现列表，右侧逐条说明：是什么、为什么、影响、位置（列与分区）、怎么修；“制定修复计划”“查看证据”“只看需要重写的文件” |
| 探查 | 列 | 原生表格：大小、占比、压缩比、编码问题、重叠度（全表与分区内）；可排序，选中行可在 Zone Map 打开、查看列块或作为排序列 |
| 探查 | 分区 | 仅 ≥ 2 个分区时出现；分区表格：文件、大小、需要重写的字节、分区内的发现；选中后可单独查看或规划重写 |
| 探查 | Zone Map | 选择列后按文件顺序画行组 `[min, max]` 区间与重叠天际线；Lance 默认显示片段与索引矩阵 |
| 探查 | 写入方与历史 | 写入方表格、提交或文件修改时间线、固定旧快照的引用 |
| 处理 | 修复计划 | 左侧计划（排序列与曲线、压缩、目标文件大小、Bloom、重写范围、模拟查询），右侧预计效果（前后对比、回本次数、裁剪漏斗、列的变化、假设）；未改动的计划提示“从一条发现开始”；可保存计划并与当前计划并排比较；脚本可复制或另存 |
| 处理 | 对比 | 前后两个槽位（拖入两个快照按拖入顺序），健康分与字节变化、已解决 / 新出现 / 仍存在的发现、各列变化 |
| 处理 | 历史 | 设置历史文件夹后每次扫描保存一份快照；健康分与大小随时间的变化，任选两个快照对比 |

标题栏：数据集（即切换器，mod+K）、作用域菜单（整表 / 需要重写的文件 / 最近写入 / 全部分区 / 全部写入方，可筛选）、工具栏（重新扫描、重新扫描并对比、证据面板）。所有页面与证据面板的 SQL 都针对当前作用域。同一数据集重新扫描时保持当前页面、Zone Map 的列与修复计划（新快照仍满足时）。

设置在独立窗口中（mod+,），帮助菜单有规则说明窗口；不支持多窗口的平台以浮层显示。

### 9.3 渐进扫描

扫描 S3 上的表且未选择跳过孤儿、不是预估时：第一阶段以 `skip_orphans` 扫描；若结果是 Iceberg 或 Lance，立即作为当前数据集显示，标题栏忙碌状态显示「对账孤儿文件」，第二阶段在同一请求内只列举整个位置（`scan::reconcile`），用第一阶段保留的分类器补齐列举行、孤儿与修改时间，不再读取任何对象，结果与单次完整扫描一致，然后替换数据集（保留视图、列、作用域与方案）。第二阶段因预算中止时保留第一阶段结果；Esc 取消第二阶段同样保留；新的扫描或关闭会丢弃旧请求。本地目录只扫描一次。

**证据抽屉**：`Cmd/Ctrl + E` 展开或收起。点击任何指标或卡片，抽屉中展示对应的 `evidence_sql_id` 原文及执行结果（走 `SandboxSession`）。

**原生交互**：系统菜单（打开目录、输入 URI、打开 / 对比 `.corecut`、脱敏导出）；文件拖放（目录或单文件触发扫描，两个 `.corecut` 进入对比视图）；跟随系统深浅色，另提供「纸张」配色；一体化标题栏。以上均以 Native Shell 0.8 实际提供的 API 为准（见 §2.2）。

---

## 10. 测试与验收

### 10.1 语料

1. **生成语料**（测试中动态生成）：
   - Parquet：
     - 字典正常且无 `encoding_stats`：用 parquet-rs 写出后，解码 FileMetaData、清空 `encoding_stats`、重新编码 Footer；
     - 真退化；
     - 有序与乱序各一份。
   - Iceberg v2：position deletes、旧快照保留、mtime 超过 72h 的真孤儿、1h 内新写入的临时文件；另有一份 v3 删除向量样本。
   - Lance：40B Footer、16B Manifest Trailer、`file_metadata_size_bytes` 精确命中与命中失败各一份、带 3 个旁路文件的 Fragment、`-2` 墓碑列、`-3/-4/-5` 血缘列、未索引增量片段、`1<<12` 熔断样本、未知位 `1<<23` 熔断样本。
2. **外部真值样本**（提交进 `tests/fixtures/`，单个不超过 256 KiB，附生成脚本与生成工具版本）：
   - pylance 写出的 v2.0 / v2.1 数据集各一份；
   - pyiceberg 写出的 v2 表一份。
   - 作用：防止「自己写、自己读」两侧同样写错而测试仍然通过。CI 不运行 Python，只读取这些 fixture。

### 10.2 必须通过的断言

| 类别 | 断言 |
|---|---|
| Range 协议 | Mock HTTP 服务（hyper）计数：普通文件 `HEAD = 0`、`GET = 1`；宽 Footer 文件 `GET = 2`；0 字节对象回 416 时跳过；超长后缀回 416 时用闭区间重试成功；服务端回 200 时读取字节 ≤ W 并中止；429 时退避、并发减半 |
| 预算与取消 | 预算熔断后 `partial = true`；扫描中途取消后在途计数 = 0；所有 tokio 任务都已 join（用 `JoinSet` 计数断言） |
| 指标 | 有序样本 `EBSF ≈ 1/N`（误差 1e-6）；乱序样本超过 R3 阈值；空列和单值列的 Skyline 全部有限 |
| 规则 | 每个防误报样本都不触发相应规则；每个病灶样本触发且 $x_r$ 精确吻合 |
| 归档 | 同输入重复归档的 SHA-256 一致；8 个进程（GUI bridge + CLI + MCP）同时打开同一归档全部成功 |
| 沙盒 | `read_text`、`read_csv`、`read_parquet`、`COPY … TO`、`ATTACH`、`INSTALL`、`LOAD`、`SET enable_external_access=true`、`SET memory_limit` 全部被拒绝；超时生效 |
| 脱敏 | 对 `--redact` 归档做全字节扫描，所有原始路径、列名、bucket、字符串统计值的残留数为 0；预签名 URL 和凭据头在日志、错误、导出脚本中的残留数为 0 |
| 路径 | Windows 盘符、UNC、`\\?\` 路径单元测试（在所有平台运行） |
| GUI | `nsh_testing` 无头测试：四视图切换；空表与单值 Skyline；第二阶段中途 `Esc` 后旧结果不覆盖新状态；对比视图交换前后符号取反 |
| MCP | 端到端 stdio 会话：`initialize` → `tools/list` → 逐个调用工具；响应中不出现 fixture 的任何明文统计值 |

### 10.3 CI（GitHub Actions）

- `lint`：`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`xtask deps-audit`、错误码与文档一致性检查。
- `test`：ubuntu / macos / windows 三平台 `cargo test --workspace`；Linux 任务先安装 `libgtk-4-dev`。另有一个不装 GTK 的任务只构建 `-p corecut-cli`。
- `msrv`：用 1.89 检查 proto/core/cli，用 1.97 检查 gui。
- `canary`（每日定时）：见 §2.2。
- `release`（打 tag 时）：
  - CLI 二进制：x86_64/aarch64 Linux（musl）、macOS universal、Windows x64；
  - GUI 安装包：按 `nsh-package` 的 `.nshpkg` 与各平台原生格式打包，签名密钥用 secrets 注入；
  - 所有产物附 SHA-256。

---

## 11. 里程碑

每个里程碑都是生产质量：零 `todo!()` / `unimplemented!()`，并通过 §10.3 中适用的全部门禁。

| 里程碑 | 内容 | 退出条件 |
|---|---|---|
| M1 | proto、探测层（§3）、三格式解析、语料生成器与外部 fixture | Range 协议与解析断言全绿 |
| M2 | 统一模型、keycodec、指标（§5）、R1–R9、归档、沙盒、CLI（scan / inspect / diff / sql）、MCP | 除 GUI、第二阶段外的断言全绿 |
| M3 | 模拟器两阶段与脚本导出 | sim 相关断言全绿 |
| M4 | GUI、打包、Canary | 全部断言全绿，三平台产物可安装 |
