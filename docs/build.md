# 源码构建

第三方依赖由根目录 `vcpkg.json` 声明，配置阶段通过 vcpkg 清单模式安装到构建目录的 `vcpkg_installed/`。
根 `vcpkg.json` 通过 `builtin-baseline` 固定端口基线提交；CI 的 `vcpkg_revision` 作业读取该固定基线，
Linux 与 Windows 服务端构建统一检出该提交。Linux 与 Windows 部署包均等待两个平台的服务端构建测试、Windows 客户端安装包与前端检查全部通过，制品内 `build-info.txt` 记录源码提交与 vcpkg 提交。
Ruvia、ZLMediaKit、FAAC、nanopb 不在 vcpkg 中，仍由 CMake FetchContent 固定获取：
Ruvia 和 nanopb 使用正式发布归档并校验 SHA-256。FAAC 保持 ZLMediaKit 兼容的 `faac-1.31.1` 归档，ZLMediaKit 固定完整提交；Ruvia 的依赖由本项目清单统一提供。
`ports/vcpkg/` 仅保留需要固定或调整的 overlay 端口：`asio` 固定官方稳定版 `1.38.2` 及归档 SHA-512（Linux 与 Windows 共用），`usrsctp` 在上游端口基础上修复导出并将内部 `timingsafe_bcmp` 重命名为 `usrsctp_timingsafe_bcmp`。

## 工具链

- 项目使用 C++20；两个平台的 triplet 将 Protobuf 与 Abseil 同样配置为 C++20，保持运行库和使用方的语言模式一致。
- CMake 3.28 或更新版本（集成测试夹具需要 3.29 或更新版本）、Git、Bun 1.4.4，以及已 bootstrap 的 vcpkg，`VCPKG_ROOT` 指向其根目录。
- Linux：Ubuntu 24.04、由 `mise` 管理的 `cross-tools/clang-cross` LLVM musl 工具链（`x86_64-unknown-linux-musl-clang` / `clang++`、`lld`、`x64-linux-musl` triplet）、`ccache`、Ninja、NASM、pkg-config、Bison、Flex、Make、curl、zip、unzip、tar、xz-utils。
- Windows：Visual Studio 2026（MSVC 14.5x，CI 使用 `windows-2025-vs2026`）和 Windows SDK；vcpkg 自行获取 NASM、MSYS2 等端口构建工具。CI 在 Windows 上运行除集成测试外的全部 CTest，依赖 `redis-server` 的单元测试在无该程序时跳过。

具体工具安装步骤与 CI 保持一致，见 `.github/workflows/build.yml`。

GCC 13 在协程的 `co_await` 表达式中处理含 `std::string` 等非平凡元素的临时初始化列表时会触发内部编译错误。
Redis 参数、消息字段及 ORM 更新字段先保存到具名局部容器，再传入异步调用，保证其生命周期覆盖挂起与恢复。
MSVC 14.5x 对含大量临时查询表达式的协程无法完成对称转移所需的尾调用（C4737，开启告警即错误后构建失败）。
此类协程把查询组合放在同类中的普通函数里，协程只等待执行；builder 入口同步复制借用的列名与选项，渲染时借用的 `db_query` 由协程持有。
请求模型的默认值规则保存为具名 `inline constexpr` 元数据，通过 `decltype` 供模型使用，避免匿名闭包引发链接属性告警；不修改 Ruvia 源码或降低编译检查。

根 `mise.toml` 管理 Bun，以及 Windows 安装所需的 .NET SDK 和 WiX。先执行 `mise install`，再通过 `mise exec -- <命令>` 使用项目版本；
其他工具同样按上述工具链准备，不需要修改全局 mise 配置。CMake 首次配置须在该环境中运行，避免缓存其他版本的可执行文件路径。

## 配置、构建与测试

先安装前端依赖：

```text
bun install --frozen-lockfile
```

Linux：

```sh
cmake -S . -B build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_COMPILE_WARNING_AS_ERROR=ON \
  -DCMAKE_C_COMPILER_LAUNCHER=ccache \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -DVCPKG_CHAINLOAD_TOOLCHAIN_FILE="$PWD/ports/cmake/llvm.cmake" \
  -DVCPKG_TARGET_TRIPLET=x64-linux-musl \
  -DVCPKG_HOST_TRIPLET=x64-linux-musl \
  -DVCPKG_OVERLAY_TRIPLETS="$PWD/ports/cmake/triplets" \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build build --config Release --parallel
ctest --test-dir build --build-config Release --output-on-failure
```

`collector-route` 和 `collector-state` 验证跨 Worker 连接替换、迟到断开和链路汇总，不依赖 Redis。
`mqtt-session` 和 `collector-protocol` 会启动独立的临时 Redis，使用随机本地端口，验证会话恢复、协议确认和 Edge 下行。需将 `redis-server` 加入 `PATH`；测试临时目录与日志位于根 `build/`，不连接生产 Redis。缺少工具时对应测试明确跳过。

### 集成测试

`tests/integration/<业务>/` 下的 Bun 集成测试注册为带 `integration` 标签的 CTest 用例，由 `ports/cmake/integration-fixture.cmake`
作为 CTest fixture 准备数据库与 Redis、启动并停止 `iot-engine`。数据库与 Redis 由环境变量提供：

|变量|内容|
|---|---|
|`IOT_TEST_POSTGRES_URL`|PostgreSQL/TimescaleDB 服务器，`postgres://user[:password]@host[:port][/database]`，账号须可建库|
|`IOT_TEST_REDIS_URL`|Redis 服务器，`redis://[[user]:password@]host[:port]`，不带库号|
|`IOT_TEST_MQTT_URL`|`open-access-mqtt-integration` 与 `mqtt-integration` 的离线重投场景使用的匿名 MQTT Broker，`mqtt://host:port`|

每个 fixture 在该服务器上重建自己的 `iot_architecture_<fixture>` 数据库，独占一个 Redis 库号（1–15）与从
`IOT_ENGINE_INTEGRATION_PORT_BASE`（默认 25100）起的十个本机端口，结束后删除数据库并清空 Redis 库；
端口块须避开本机临时端口范围（Linux 默认 32768–60999），否则出站连接占用端口会使 fixture 启动失败。
进程配置、日志与测试状态位于构建目录的 `integration/<fixture>/`。只允许本机地址，禁止指向生产服务。
缺少变量时用例以返回码 77 明确跳过。并行的 fixture 各自运行带连接池的 `iot-engine`，PostgreSQL 的
`max_connections` 需提高到 500（默认 100 会报 `too many clients`）。该库只用于测试，关闭 `fsync`、`synchronous_commit` 与 `full_page_writes`：
每个 fixture 的 `DROP DATABASE` 都会强制检查点，开启时宿主磁盘刷盘可让无关事务的提交停顿十余秒。本地使用官方镜像：

```sh
docker run -d --name iotci-postgres -p 127.0.0.1:25432:5432 -e POSTGRES_USER=iot_test -e POSTGRES_PASSWORD=iot_test timescale/timescaledb:latest-pg18 -c max_connections=500 -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c log_min_duration_statement=500 -c log_lock_waits=on -c deadlock_timeout=1s -c log_checkpoints=on -c log_autovacuum_min_duration=1000 -c "log_line_prefix=%m [%p] %d %a "
docker run -d --name iotci-redis -p 127.0.0.1:26379:6379 redis:latest
docker run -d --name iotci-mqtt -p 127.0.0.1:21883:1883 eclipse-mosquitto:latest mosquitto -c /mosquitto-no-auth.conf
IOT_TEST_POSTGRES_URL=postgres://iot_test:iot_test@127.0.0.1:25432/postgres \
IOT_TEST_REDIS_URL=redis://127.0.0.1:26379 \
IOT_TEST_MQTT_URL=mqtt://127.0.0.1:21883 \
ctest --test-dir build --build-config Release --output-on-failure -L integration -j 4
```

Linux CI 以 GitHub Actions `services:` 提供同样镜像并运行 `ctest -L integration`。fixture 的 `.env` 开启 `HTTP_ACCESS_LOG`，
`engine.out` 为每个已提交响应记录方法、路径、状态与耗时；PostgreSQL 记录 500 ms 以上语句、锁等待、检查点与自动清理。
CI 每次运行（无论成败）都把 fixture 日志、PostgreSQL 与 Redis 服务日志，以及单元测试与集成测试各自的 CTest 控制台日志和完整 `LastTest.log` 上传为 `test-logs-<提交>-<尝试次数>`（Windows 为 `windows-test-logs-<提交>-<尝试次数>`），保留 90 天，
偶发失败或耗时异常可事后按时间线对照。
`windows-native-backend-integration` 仅在本地 Windows 构建中注册，
需 `IOT_ENGINE_WINDOWS_CLIENT_PROBE` 指向 Windows 客户端构建的 `vpn_platform_http_probe.exe`；
`windows-http-sse-integration` 由 `clients/windows` 的 `windows-native-tests` 运行。
前端与契约测试在仓库根执行 `bun test ./tests/web`。`tests/web/edge/terminal-state.test.ts` 默认从 `PATH` 启动临时 `redis-server`；也可设置 `IOT_TEST_REDIS_URL` 指向专用于测试的 Redis，CI 使用该方式连接独立服务容器。

前端样式按 `theme → antd → utilities` 分层，仅加载 Ant Design reset 和 Tailwind 主题、工具类，不加载 Tailwind preflight。面包屑中的原生下拉按钮显式清除默认边框、背景和内边距；自定义内联内容统一顶端对齐，避免浏览器默认外观和基线空隙影响顶部导航对齐。

权限恢复、租约恢复及链路 SSE 竞态测试为每次执行启动独立的本地 Redis 和应用进程，故障注入不影响其他 fixture。
这些用例还需要可执行的 `redis-server`，由 CMake 的 `REDIS_SERVER_EXECUTABLE` 定位；日志和进程记录仍位于对应 fixture 目录。

Windows 本地构建：

```powershell
cmake -S . -B build -G "Visual Studio 18 2026" -A x64 -DCMAKE_COMPILE_WARNING_AS_ERROR=ON
cmake --build build --config Release --parallel
ctest --test-dir build --build-config Release --output-on-failure
```

根 `CMakeLists.txt` 未显式指定 `CMAKE_TOOLCHAIN_FILE` 时从 `VCPKG_ROOT` 选择 vcpkg 工具链；
Linux 默认使用 `x64-linux-musl` triplet 与 `ports/cmake/llvm.cmake` 链式加载工具链，Windows 默认使用与静态 MSVC 运行库匹配的 `x64-windows-static` triplet。
首次配置会编译全部 vcpkg 端口，耗时较长；设置 `VCPKG_DEFAULT_BINARY_CACHE` 可复用二进制包，启用 `ccache` 可缓存编译单元。

当前固定 Ruvia [v2.0.0 正式版](https://github.com/hyird/Ruvia/releases/tag/v2.0.0)重发后的提交 [`e251100`](https://github.com/hyird/Ruvia/commit/e251100ba8c0800f34f7ae1459aeebc9a9a8e8dd)。构建按提交下载并校验 SHA256，不依赖可移动的标签，不应用本地补丁。服务端链接 `ruvia::db` 并显式注册 PostgreSQL 与 Redis；不依赖数据层的目标继续链接对应的 Ruvia 组件。
数据库从 `0001_initial` 安装，`0002_binary_packets` 将新采集的原文改为二进制存储，不重写旧历史分块。`0003_outbox_wake` 让普通业务和 VPN 分别唤醒。`0004_single_process` 删除采集归属代次和逐批加锁函数。`0005_local_reports` 取消采集批次、投递结果和审计日志的多余通知。`0006_local_delivery` 保存开放投递的目标进度与重试，`0007_local_commands` 切换直连命令，`0008_local_gb` 删除旧国标租约表和流游标。`0009_local_changes` 卸载业务通知触发器和旧离线复核队列；告警记录保留，截止时间从规则与已提交的设备活动重建。Ruvia 核对 `sys_schema_migrations` 中全部已应用 ID 和校验和。`telemetry_frame` 的运行策略不写迁移历史。迁移后在持有 advisory lock 的单个事务中比对 TimescaleDB 的分块间隔与压缩作业，仅在不一致时调整，失败整体回滚，已匹配时保留原压缩作业。
同基线升级继续按顺序应用 `0010_policy_recovery`（结清改绑前遗留的告警、清退过期同步源）、`0011_vpn_config_intent`（保留尚未下发的配置版本和操作人）、`0012_edge_task_delivery`（索引待下发任务及 IO 回执截止）、`0013_command_order`（同设备在途命令顺序）、`0014_local_edge_tasks`（退休旧的 Edge 任务唤醒，不删除任务或死信）和 `0015_io_ownership`（按节点及通道保护 IO 控制权）。旧告警按原设备生成恢复通知，不改写已确认的历史。
额外的取消源通过地址稳定的 `ruvia::stop_group` / `linked_operation_options` 组合，其寿命覆盖使用其 token 的等待与 join。`with_options` 替换用户取消源而非累加；请求作用域的数据库、Redis 和 HTTP 能力仍保留框架绑定的请求取消，不能被覆盖。
桌面 VPN 的 SSE 断开后，租约清理在接收连接的同一 Worker 上使用独立的 `web_worker_context`，不继承已取消的 HTTP 请求；正常断开只移除该连接的租约，Worker 停机时仍由租约过期回收。
普通路由使用 `buffered_context&`，流式路由使用 `stream_context&`。响应状态、首部和 Cookie 显式传给 `response_options`；流式与 SSE 首部传给 `stream()` / `stream_sse()`。`co_await commit()` 返回空值时（HEAD/304）正常结束，不生产正文；否则使用返回的 writer，写完调用 `co_await std::move(*writer).finish()`。提交前失败仍转为原 HTTP/JSON 错误。
需要 SSE 的接口按 HTTP `Accept` 协商：仅提供事件流的接口可接受 `*/*` 或缺失的 `Accept`；同时提供 JSON 和 SSE 的开放查询按权重选择，同权或缺失时优先 JSON。若所有可用表示均被排除（例如 `q=0`），返回 406，不建立订阅或 VPN 租约。
Redis Pub/Sub 的 `read()` 返回恰为确认或消息之一的类型化事件：确认名称为 `optional`（缺省为 nil 退订确认），消息的 `pattern()` 有值即模式投递。WebSocket 关闭码使用受检 `websocket_close_code`，Edge 网关的 1002/1008/1011 与压缩参数（`deflater_.compression_level_ = 9`、启用 context takeover）保持不变。
Ruvia 使用 Asio 的公开运行时配置与 disposition API，与 `ports/vcpkg/asio` 固定的 `1.38.2` 配套。
每个 Worker 通过 `LiveHub` 复用一条独占 Redis Pub/Sub 连接，不随 SSE 连接数增长。订阅确认及断线重连后重新验证会话并对齐快照。Pub/Sub 只通知，可靠结果仍从持久化结果及序号/ACK 恢复。同 Worker 内，`features/` 可直接引用 `modules/` 的 `.service.h`、`modules/` 与 `features/` 共同引用 `service/entities/` 中的表实体，反向调用经由 `service/common/<领域>/*.port.h` 中的端口执行。PostgreSQL 与 Redis 错误统一通过 `backend_error_code` 和标准 `std::error_code` 判断。
应用在事务提交后直接激活配置更新、命令和投递，按实际变更通知页面。审计日志和投递结果不触发重新鉴权。页面刷新不写 Outbox。服务不监听 PostgreSQL 通知，也不轮询数据库寻找变化。运行中请通过管理 API 修改配置和授权；直接写库不会主动刷新内存、推送视图或唤醒投递。
数据库提交回包丢失时，服务等待原事务结束，再按受影响的资源复核权限、配置和待办。请求报错不代表事务已回滚；先核对当前状态，命令重试须复用原幂等键。采集按原采集标识核对已提交记录，补齐实时和历史订阅，不重复产生告警或下行。
频道由实际 `REDIS_DATABASE` 显式派生，DB0 也不使用裸频道；Redis `SELECT` 本身不隔离 Pub/Sub。SSE 的权限缓存只属于当前连接，收到 auth 或丢失订阅时失效，恢复后只发送一次完整快照。终端输出一直保留到浏览器序号 ACK，取消订阅后仍能重放未确认帧。开发代理在 SSE 上游 close/error 时结束下游，浏览器仅在真实断流时有界退避重连。
重订阅全部确认后、连接重新就绪前再次清空权限缓存并推进 generation，防止断线期间在途查询重填旧授权。第三方 SSE 在首帧提交前的认证、范围及查询错误保留原 HTTP 状态和 JSON；已建连后的撤权才使用 SSE error 并结束连接。终端刷新令牌不会丢弃待渲染帧：已接收但未渲染的重放不提前 ACK，已渲染帧重放会重发可确认序号，原 ACK 或重放 ACK 首次成功只推进一次渲染队列。
接入配置变更直接唤醒读取者。同一 PostgreSQL 只读快照生成一个不可变运行版本，完整校验和建索引后通知 Collector 和实时视图。重载失败继续使用原版本。排序、分组和备注不触发重载。设备及模型按实际引用通知采集方和持有相关设备的 Edge 会话，不借页面主题重读配置。
SSE 可见范围的修改直接送到持有连接的 Worker，校验会话身份后确认。查询挂起期间范围再次变化，旧结果不会发往新范围。调试租约按自身截止续期，不依赖页面是否持续有增量。

Collector 和 Service 是同一组 Worker 上的两类业务。直连与 Edge 的采集由接入 Worker 解析、攒批、计算派生值和告警、判定存储间隔并提交 PostgreSQL，不按设备 UUID 再分片，不经 Redis 或其他 Worker 转交样本和确认。Service 负责管理 API、查询、SSE 与外部投递。

本地缓冲中推送和轮询一起攒批，达到 256 条、8 MiB 或首条等待满 20 ms 即可提交，单批最多 1024 条、8 MiB，超过字节上限的单条独占一批。上一批提交期间已经等够的样本不再等待。历史、快照、告警、同步源值和已订阅设备的开放接入事件在同一事务提交。同步命令和 Webhook、开放 MQTT 投递不阻塞下一批采集。投递容量用完时，新事件留在 PostgreSQL 中等待。

普通采集只在本事务内设置 `synchronous_commit=off`，PostgreSQL 提交成功即 ACK，不额外等待 WAL 刷盘。异常断电或数据库崩溃可能丢失最近几百毫秒已确认的普通采集，实际窗口取决于 PostgreSQL 和存储，不是硬上限。新布局、告警、可靠外部动作、配置、命令、授权与审计使用数据库正常提交策略；不要在生产库全局关闭同步提交或 `fsync`。

同步规则按目标设备保序，每个 Worker 最多并行推进两个目标。每条规则独立复核源值和死区，提交成功立即更新该规则基线。一个目标等锁或退避时，其他目标可继续。未变化的规则保留确认基线，相同源值不重复写入恢复状态。

`telemetry_frame` 每次采集一行，按布局写入数值；点位名称、单位、类型存于内容寻址的 `telemetry_layout`。单条和分片原文按顺序保存在帧中。多条采集共用的 MQTT 报文只在需要保存历史时写入 `telemetry_packet`。本批按报文标识去重，原文与引用帧在同一事务提交；跨批和重投复用标识，全部有效记录提交成功后才确认整包。管理端历史查询仍返回十六进制数组，只有能查看整包所有设备的用户可见共享原文。无法确认归属、部分授权或撤权时只返回本设备点值，原文为空数组。旧 MQTT 原文没有整包范围，仅超级管理员可读。

`telemetry_state` 按需写入。普通帧只写历史，快照按设备错峰约 30 秒一次，累计 256 帧也会触发保存。间隔过滤、乱序、派生窗口等历史推不出的变化与样本一起保存。首次处理、设备配置失效或事务失败后，从快照及后续历史恢复。

设备换 Worker 时，只等该设备已经接纳的样本和在途到期操作，不等其他设备。若接管取消，原归属继续保留责任；若已完成移交，新归属主动恢复派生、离线截止和同步待办，不依赖首报是新样本。Edge 会话用一个在途名额等待交接，仍能响应 Ping、识别重传，下一条新样本不能抢先入队。正常采集只查本地归属，不逐批加锁。

告警规则、同步路由和投递订阅按来源独立更新。配置提交后，仅受影响设备的样本和到期操作在本地暂留，仍计入容量；同批其他设备照常提交。读取失败保留旧快照并退避重试，不能把未知的订阅当作无订阅提前确认。新版本生效后按设备原顺序继续。

每个 Worker 的采集缓冲总额为 128 MiB，含已取出但尚未处理完的批次。积压达到 48 MiB 时，暂停本 Worker 的新一轮周期轮询，每秒退让一次，不拖延握手、命令和应答超时。恢复后按设备相位继续，错过的周期不补采。轮询最多占 64 MiB；接收推送时为在途轮询留出 16 MiB（不超过轮询剩余额度）。超限的推送不确认，超限的轮询结果丢弃并计数。进程崩溃会丢失尚未提交的轮询样本。数据库瞬时错误持续重试，内容被数据库拒绝的样本单独隔离、记录且不确认，不影响同批其他设备。

MQTT QoS 1/2、SL651 和 EdgeNode 在提交成功后确认，断线或重启后由对端重发未确认报文。每台设备按到达顺序保留最近 256 个完整采集标识。连续入库的采集从历史恢复标识，快照只保存起点；乱序或未写历史的部分随快照保存。普通帧直接插入，窗口外重投撞主键时，按设备、观测时间和采集标识批量核对，已入库的样本不再推进最新值、告警和同步。

监控 `iot_engine_workers` 和 `iot_engine_telemetry_` 前缀的 `samples_total`、`frames_total`、`snapshots_total`、`commits_total`、`commit_microseconds_total`、`commit_retries_total`、`discarded_total`，以及 `devices`、`buffer_bytes`、`deferred_polls`、`rejected_samples`。`buffer_bytes` 在批次释放后或数据库重试前采样，重试期间包含尚未提交的批次。`deferred_polls` 计推迟调度的次数，不是已采样后丢弃的条数。

HTTP、设备 SSE 和开放接口共用 Live View。只有活跃订阅保留授权设备快照与在线截止时间，首读、失效或断线恢复时从库读取。归属方只向有订阅的 Worker 投递不可变增量，不经 Redis。连接路由的有效期不等于设备最近上报时间。

秒采按设备错峰，使用绝对时刻安排下一轮，错过的周期不补发。

## 单进程升级

部署方必须保证一个 PostgreSQL 数据库只运行一个服务进程，配独立的 Redis 逻辑库。服务不持有运行期实例锁，不会阻止误启动第二个进程。升级前先停旧进程并备份两库，再迁移、启动；不允许新旧版本混跑。

升级前删除 `.env` 和进程环境中的 `SERVICE_WORKERS`、`COLLECTOR_WORKERS`，改用 `WORKERS`（1–64）。遗留任一旧变量都会拒绝启动。省略 `WORKERS` 时按 CPU 线程数扣除媒体预留后取值，最少 1，最多 64。先按新连接预算核对数据库容量，不能直接把两组旧配置相加。

1. 从 `0005_local_reports` 或更早的同基线版本升级时，先停止新请求和设备输入，让旧程序完成投递、重试和在途命令。停旧进程，备份两库；保留原 Redis 配置和 MQTT 会话，不切库、不清库。
2. 使用新程序执行 `--migrate-only`。迁移前检查 `XLEN` 为零的旧流：`iot:channel:open-access:event`、`iot:channel:open-access:audit`、`iot:channel:open-access:delivery-result`、`iot:v3:command-result`、`iot:gb28181:projection`，以及 `ZCARD iot:open-access:retry:schedule` 为零。未排空会拒绝升级，恢复旧程序处理后重试。新装和已升级的库迁移不需要这项 Redis 检查。
3. 启动新程序。历史命令不变，旧连接上未认领的命令过期拒绝；已认领但结果不明的命令在原截止时间转为 `UNKNOWN`，不重发。设备重连后重新建立路由。
4. 不同基线准备独立空库。同名基线校验和不符、存在未注册迁移记录都会停止启动。不要改写旧库迁移记录。回滚时恢复旧程序及配套的两库备份。

- 初始表、约束、索引、触发器与种子直接编入服务端，部署时无需附带脚本。`--migrate-only` 从 `0001_initial` 按序应用未安装的迁移，核对已安装版本的校验和并协调存储策略。
- `telemetry_frame` 按设备分段压缩，按时间和采集 ID 排序。边缘迟到数据按采样时的配置版本解析，只补历史。
- `outbox_event` 保存可靠外部动作。普通动作和 VPN 分开认领，认领期 60 秒。每类最多 100 条在途、4 MiB，超大单条独占窗口。同一资源按顺序发送，独立资源不互等；结算失败只按原认领重交回执。`OUTBOX_RETENTION_DAYS` 控制已发布事件保留期（默认 30 天，`0` 关闭），不清理待发、重试或死信。清理按最早可回收记录的截止时间进行，没有候选时等待发布或重试结束。
- 普通待办、VPN 和外部报告分别由自己的提交事件或最近截止唤醒。密钥同步首投、Edge 快照直接确认、调试续期或关闭直接更新维护状态，不靠下一次派发刷新指标。调试到期项计入积压条数，不计入最老待办年龄。年龄跨阈值只触发一次采样；队列空闲时没有周期查询。最后一次重试成功、过期或因撤权取消时，立即重算回收截止；结算回包丢失则先按原标识确认结果，不重复发送。
- 开放接入按空闲名额取各设备队首并复核授权。首投全进程最多 128 个并发、同设备每轮最多 4 个，重试另有 4 个名额。投递正文和目标参数总预算 4 MiB，超大单条独占一批。每轮发出后最多等 5 ms 合并回执，不等慢目标全部完成。只剩一个首投目标时，成功日志和父事件一起提交，不再另存成功进度。部分完成的事件按目标续投；失败目标保留原正文、到期时间和事件 ID。通知重投不会重新执行设备命令。
- 网络投递成功后若结算失败，保留回执和原日志 ID，只重试写回，不重新发送。进程停机时不再向关闭中的连接池补写。外部接收方可能在重启后再次收到同一个 `deliveryId`，应按该 ID 去重；结果不明的已认领设备命令不重发。
- 开放接入投递每次都复核授权。普通数据首投复用已应用对应事件的 Live View，增量尚未到达或重启后从数据库恢复。仅更新最后使用时间或 IP 不刷新全局权限；停用、轮换、过期时间与授权范围变更仍触发刷新。凭据撤权保留可靠待办，防止缓存刷新失败后旧密钥继续生效。
- Edge 空快照随配置版本保存。下行仍由节点持久队列保证恢复，进程内只唤醒持有连接的 Worker，过期任务按最近截止时间执行。VPN 撤销后地址保留至旧 Peer 清理成功。GB28181 控制和有序投影留在原 SIP Worker；重启清除旧在线标记，保留设备目录。
- 固件目录启动时恢复一次，之后由上传、任务结束、删除注册申请的 Worker 或最近截止时间触发清理。运行中任务引用的固件不回收；已登记固件从上传和最后一次任务完成中较晚的时间起保留一小时，先提交记录删除再清理文件。未登记的 `.bin` 文件按最后写入时间保留一小时。

Redis 稳态连接预算为 `WORKERS × (REDIS_POOL_SIZE_PER_WORKER + 1)`，默认每个 Worker 一条普通命令连接和一条订阅连接。阻塞池按需另建，容量为每个 Worker 一条。用部署实例的 `CONFIG GET maxclients` 核定容量。升级已有构建目录时先取消旧源码覆盖：`cmake -S . -B build -UFETCHCONTENT_SOURCE_DIR_RUVIA`，依赖必须从上述新 pin 下载。
`/internal/health/ready` 检查 PostgreSQL、Redis 和所有 Worker。各 Worker 每 5 秒更新本地心跳，未收到心跳或连续 15 秒未更新即判为不就绪。`/internal/metrics` 按请求读取进程内指标，存储不可用时仍能查看。Outbox 在启动、队列变化和待办年龄到达告警阈值时采样；最老待办年龄按读取时刻计算。全局队列读数只在实际采样的 Worker 下输出一次，采样者可以变化。
查询直接将拥有存储的 `db_expr` 与 `db_predicate` 交给 Builder；PostgreSQL JSON 字段通过 `pg_expr::json_get()`、`pg_expr::json_get_text()` 读取。
需要复用 SQL 节点时在目标查询上使用 `expression(query)`，不为转换表达式另建查询。
`db_query` 组装通用语句并通过 `compile(driver, mode)` 编译；需要 `DISTINCT ON` 等方言子句时用 `pg_query`，保留参数绑定与事务边界。
业务读写使用实体 `repository().query_builder()` 与写 Builder。单条查询使用仓储 `find_first()` 或 Builder `get_first()`，无匹配时返回空值。
`db_find_options`、CTE、窗口与 upsert 的 span 参数使用具名容器，覆盖 Builder 导入前的借用期；
使用 `db_do_update` 明确指定冲突目标和 `db_conflict_update` 更新规则，用 `db_do_nothing` 跳过冲突行。实体 Builder 通过 `update_columns_` 限定默认更新列，`update_set_` 指定自定义赋值，保留状态和操作员自定义字段。直接调用 `db_query::on_conflict()` 时，两组赋值列不得重复。
读写 Builder 的 `query()` 视图用于组合事务 CTE，调用方先保存具名 Builder；导入时克隆 AST 与参数，覆盖源 Builder 的借用期。
复杂查询使用公开的无实体 LATERAL JOIN 与 `db_selection::star()`，保持关联条件、星号展开和原子提交边界。
Ruvia 的 mimalloc 依赖由根 `vcpkg.json` 统一提供；仅在非 Windows 平台启用 `override`，并由 Ruvia 整体链接静态库以替换进程的 `malloc` / `new`。Windows 保持原有分配器集成。
Ruvia 已移除 `request_memory`、`process_resource()` 及上下文的 `arena()` / `pool()`；Model、查询、结果与任务使用各自拥有的存储。应用仅为自身临时容器保留操作级标准 PMR arena，普通 PMR 容器使用标准默认资源，序列化响应不借用 arena。业务运行状态、连接及异步操作仍归所属 Worker。
Model 的数值与布尔字段使用原生 C++ 类型。`is_present` 只表示输入中实际出现的字段，默认值和程序赋值不改变它；用 `is_null` 区分显式 `null`。`apply_model_patch` 只更新输入中出现的可写列，创建时需另行写入业务默认值。字符串长度约束用 `RUVIA_MIN_BYTES` / `RUVIA_MAX_BYTES` 保留 UTF-8 字节界限。
`json_value::parse()` / `json_object::parse()` 返回 `tl::expected<值类型, model_parse_error>`，复制或接管根值；仅在输入保持有效且不变时用 `json_value_view` / `json_object_view` 借用原文。`get<json_value>()` 提取的子值可独立留存。用 `json_value::from()` 从标量或模型直接构造 JSON；传入字符串会生成 JSON 字符串，不解析其内容。`parse_json<Model>()` 与 `from_json<Model>()` 分别从原文、已有令牌或视图解析拥有型模型。

SQL 实体使用 `column<"字段">()` 构造条件和赋值，纯列名通过 `column_name<"字段">()` 读取，Redis 实体列名通过 `column_index<...>()`、`columns_type` 和列描述的 `name.view()` 读取；数据库操作通过 `in_transaction` 获得事务，正常返回自动提交、异常回滚；事务级排他锁使用 `pg_transaction` 的 `advisory_lock` 与 `try_advisory_lock`。
`db_field::as<T>()` 按结果类型解码，SQL NULL 返回空值；仅文本列使用 `std::string_view`，并在结果集生命周期内消费。
列表可用 `project_as<Out>(std::move(rows))` 持有行集，编码时仅输出 `Out` 声明的字段。需要补充业务字段时，用 `from_entity<Out>(std::move(row))` 移出已匹配的列。`for_each_borrowed` 的行视图只在同步回调内使用；`std::span<const T>` 等借用输出须在源存储失效前完成编码。
`c.file()` / `c.static_file()` 在调用时取得路径选项的所有权，返回的异步任务必须 `co_await`；
`firmware-download` 回归测试覆盖路径生命周期、中文文件名、完整下载、HEAD 和 Range。

管理端、后台媒体代理及测试 Controller 使用无框架基类的 `final` 类，并通过
`RUVIA_ROUTES_BEGIN(Type)` 声明路由；Middleware 使用 `invoke(context&, next&)`，不继承框架类型。`context::state().bind()` 在作用域内绑定状态，`state().get<T>()` 读取已绑定值：全局校验中间件绑定默认错误码，路由中间件可覆盖；管理 SSE 由认证中间件绑定用户快照能力，未请求快照时不查询。
既有路由、权限及字段校验顺序保持一致，入口通过公开 `ruvia::exception_text` 记录 UTF-8 失败原因。

`set_static_root` 默认驻留不超过 64 KiB 的文件，
总预算为 16 MiB；默认每秒在 Worker 外重建快照，各 Worker 在请求之间采纳，验收须覆盖入口资源、条件请求和固件 Range 下载。
连接、请求体、HTTP 客户端及 WebSocket 接收使用公开的 `http_io_buffer` 管理准备、提交与消费，
项目不依赖此前的字符串覆盖写入实现；静态根目录绑定已打开的目录句柄，文件响应读取后复核身份。
无法从上下文推断类型的 PostgreSQL 无符号参数使用 `numeric`，保留完整 `uint64_t` 范围；
升级验收包含实际数据库表达式、分页与时间字段读写，以及语句失败后连接的继续使用。

服务通过 HTTP/1.1 提供接口，项目继续通过 Nginx 终止 TLS 并反代后端；显式关闭 Ruvia 默认启用的 HTTP/2、HTTP/3 构建选项，不引入未使用的 nghttp2、nghttp3、ngtcp2 依赖。
每个 Worker 启动时建立 `DB_POOL_SIZE_PER_WORKER` 条 PostgreSQL 连接（默认 2，允许 2–4），采集、HTTP、SSE 快照和后台任务共用。事务外的并发查询由 Ruvia 自动流水化，显式事务独占连接直至提交或回滚。稳态连接预算为 `WORKERS × DB_POOL_SIZE_PER_WORKER`。`max_connections` 还需为迁移和其他客户端预留余量。取连接最多等待 5 秒，逐语句查询超时 30 秒；禁用整段事务租约截止时间，避免大型事务和历史迁移被默认 60 秒上限中断。
独立 PostgreSQL、Redis 和 HTTP 客户端统一通过 `executor()` 获取操作能力。应用通过 `app.install(ruvia::use_db(...))`、`app.install(ruvia::use_redis(...))` 和 `app.install(ruvia::use_http_client(...))` 注册，每个 Worker 持有独立客户端；请求与 Worker 上下文使用 `ruvia::db(host)`、`ruvia::redis(host)`。公网 IP 查询和媒体代理显式禁用默认重定向，分别保持拒绝 302 与原样透传 302 的契约。
设备 TCP 和 SIP 使用接入 Worker 的 `event_loop_ref`，不另建线程池。句柄及结果在所属客户端释放前销毁，客户端在所属循环完成 `shutdown()` 后再关闭线程。
`event_loop_ref::submit()` 返回提交结果，接受后提取 `root_task`，完成或异常通过 `std::move(task).take_value()` 消费。应用通过 `set_workers(config)` 配置 Worker 数量，`worker_refs()` 取得 Worker 列表，并显式安装进程信号处理。Worker 内合并唤醒与单次完成通知通过 `service/infra/worker/` 的 `WakeLatch` / `makeWorkerCompletion`（基于公开 `ruvia::pool_lease_scheduler`）实现，不再使用已移除的 `channel` / `one_shot`。
JWT 通过 `verify_jwt_claims` 校验签名和自定义字段；失败保持既有认证错误契约。固件上传通过 `context::body_stream()` 分块读取；媒体 POST 用 `read_body()` 获取正文。HTTP 客户端通过 `send()`、`bytes()` 和 `body().pipe_to()` 的结果判断发送、缓冲读取和流式转发是否成功。WebSocket 升级后，处理器接收 `upgraded_context&` 与 `websocket&`，继续在接入 Worker 上复核权限。

`PUBLIC_IP_ENDPOINT` 和 MQTT Broker URL 中的 IPv6 地址须加方括号。显式端口须为 1–65535 的十进制整数，不能留空或带前导零。升级前请将 `mqtt://broker.example:01883` 这类地址改为 `mqtt://broker.example:1883`。

`PUBLIC_IP_ENDPOINT`、开放接入 Webhook 与 MQTT 推送在连接前逐个校验 DNS 解析地址。默认禁止私网、回环、CGNAT 和 IPv6 ULA；内网部署须显式设置 `IOT_ALLOW_PRIVATE_OUTBOUND=true`。此开关不放行未指定地址、链路本地或组播地址。Webhook 不跟随重定向。自定义请求头不得重名（忽略大小写），值不得含制表符。

认证入口拒绝重复凭证。Edge 网关和调试 WebSocket 各连接使用容量为 1 的 `async_semaphore` 串行写入，许可由接入 Worker 持有至整帧发送完成；关闭时不撤销在途写入。调试 WebSocket 单条消息上限为 64 KiB，分片合并或解压后超限以 `1009` 断开。调试信封拒绝未知字段和重复字段。

### Worker 装配与启动顺序

环境变量由进程及各组件的配置入口一次解析，装配阶段复用配置值，不在每个 Worker 重读。
进程身份在 `server.cpp` 生成一次，按 Worker 注入不可变的 `common::WorkerIdentity`；
UUID 的时间戳和 74-bit 序列由每个 Worker 的 `common::UuidV7State` 值持有，
`utils::nextUuid(state)` 显式借用该状态，时间前进或序列溢出时获取随机熵，无全局生成器或锁。

所有 Worker 使用相同的组件和启动顺序。启动事件只执行一次配置投影、开放接入授权重建和旧在线状态清理。按已有派生截止、离线规则和待同步源恢复必要状态，不全量加载设备最新值。全部 Worker 完成初始化、建立本地处理能力后才开放接入，失败不进入就绪。

无连接归属的工作在触发事件的 Worker 处理；涉及连接的操作交给连接所属 Worker。只有可能重复、乱序或超出容量时才协调。超时和重试由本地截止事件触发，不设固定任务 Worker 或全局调度器。采集配置、告警规则、同步路由和投递绑定共享不可变快照，构造失败保留旧版。设备的派生窗口和离线规则共用本地最近截止，条件已全部到期且没有新的静默或恢复边界时，等待下一次活动或配置变化。
需要合并的同类事件只唤醒一个处理者，不广播抢占，也不按资源哈希固定 Worker。GB28181 的控制和投影跟随接入会话；共享 TCP 的设备共用一个写入通道，单个注册到期不会断开其他有效注册。

`service/assembly/` 的 `ComponentLifecycle` 管理进程和各 Worker 的组件生命周期，`observability` 记录状态。启动前完成注册，启动后不再接受新组件；启动失败或停机时，按启动顺序逆向停止已启动的组件。
各 Worker 的常驻任务由 `infra::WorkerTaskGroup` 监管。组件按显式依赖启动，收到所有任务的业务就绪信号后才对外就绪。部分启动失败会取消并等待已经接纳的任务；就绪后未取消却退出或抛错时，组件标记为 `failed`，就绪探针返回非就绪。停机先取消，再等待所有任务退出，最后释放依赖。
不可恢复的任务故障取消同组任务；同一次启动的首次故障原因不会被回滚或停机状态覆盖。
`runtime-single-process-integration` 验证投影完成前不就绪，以及 `SIGTERM` 后进程正常退出。
Collector 与 GB28181 在同一个 Worker 根任务中装配。停机信号直接唤醒该任务，无须再次入队；停止接入并等待会话、计时器和媒体回调退出后再释放运行资源。
设备协议端点位于 `gateway.transport.h`，保留唯一 Ruvia 路由宏和固件线协议。
transport 只持有本连接的 WebSocket 读写适配，不直接包含或调用 processor/runtime；
各业务域负责端口适配和取消传递；`service/assembly/worker_ports.cpp` 只绑定端口并为每个 Worker 注册 `ConnectionDriver`，
runtime 在原 Worker 持有连接生命周期并经 protocol 解码、交所属 processor 执行业务。
后台业务持久化归 processor，清理调度归 runtime，不建立跨 Worker 回调。

## 连接状态与下行

TCP Client 创建主动目标时由处理配置事件的 Worker 认领。同一目标只有一个拨号方，重连保留归属；其他目标变化不迁移现有连接。TCP Server 在各 Worker 保留接入配置。路由按设备登记，管理查询只读取当前连接的身份副本。替换时通知原 Worker 关闭旧连接；断开时核对 Worker、连接和会话代次，迟到的断开不会删除新路由。
链路诊断按链路合并各 Worker 的状态。单个目标断开时，该目标显示重连中，仍有其他连接的链路保持已连接。最后上报时间、在线超时和最新指标从快照和后续历史恢复，不依赖 Redis 路由。

直连命令持久化后按设备保证顺序，交给连接所属 Worker。编码和实际写入前复核路由、连接代次和执行配置。回执在收到它的 Worker 上批量结算，写回重试不重复操作设备。确定未发送可按失败结算；可能已经执行的非幂等命令保留不确定结果，不自动重发。

Edge 配置、终端、串口、命令、VPN 和任务分别唤醒持有会话的 Worker。心跳不扫队列，不轮询配置版本。未确认的配置按截止恢复，相同内容重新下发不重置派生窗口；候选被拒绝时，仍按节点已应用的有效版本解码。网络和固件待办持久化后再下发，只有确定未发送时才重新排队。切换网络可能导致断线，同一节点重连后可按原任务 ID 回报结果，不重发网络操作。短期控制不跨连接代次。

第三方许可证随制品打包：

```text
cmake -DDEPENDENCY_BUILD_DIR=build -DDESTINATION=build/artifact -P ports/cmake/stage-third-party-notices.cmake
```
