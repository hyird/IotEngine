# AGENTS.md

- 默认中文，路径、命令和标识符保留原文。能推导就执行，仅实质性歧义提问。
- 改前查 `git status`，保留他人改动。先读公开声明、真实调用方和相关测试。
- **正确性与并发安全 > 可维护性 > 实测性能**。本文件只写长期约束，同主题合并，不记流水账。

## 设计与分层

- **高内聚、低耦合**：按业务边界组织模块，将紧密相关的数据和行为放在一起。模块间只依赖必要的公开契约，不暴露内部实现。
- **单一职责原则（SRP）**：模块、文件、类和函数各自只承担一个职责。因同一原因变化的逻辑聚合，因不同原因变化的逻辑分离，不按 URL 或行数机械拆分。
- 同类能力只留一条主链；优先值语义与直接调用，至少两处真实复用才抽象，禁透传壳、假设性扩展点和伪异步/伪事务。
- **先消除重复工作，再复用资源。** 同一阶段只查、解析、编码、建索引一次，不跨一致性或生命期边界缓存。新增池、订阅或定时任务先核算 Worker、会话和目标数带来的总成本。
- 固定约束编译期检查，启动配置整体验证后接流量，热更新校验完整候选再原子替换，非法值报错并保留旧值。外部输入在信任边界校验一次；权限、归属或消息边界不明则拒绝。
- 重构保留 API、协议、权限、DTO、表名、迁移及安装身份。外部变更须验证迁移方案；内部一次迁完调用、装配、构建、测试和文档，删除旧实现、别名与兼容旁路。

`service/server.cpp` 是唯一启动和生命周期入口，`service/assembly/` 私有实现负责 Worker 创建与端口绑定，业务代码禁反向依赖装配。文件用小写 `snake_case`、业务名加职责后缀；复杂领域按子业务分目录，简单领域保持扁平。子目录归顶层业务所有，`modules/system/` 下按模块独立归属。遵守[架构依赖检查](tests/unit/architecture/architecture-test.cpp)，依赖无环，不另建平行业务层。

- `modules/`：管理 API。Controller 只接路由、参数、中间件与响应，调用本模块管理服务（`.service.h/.cpp`），不引实体或其他模块实现。
- `features/`：后台任务与设备接入。处理器（`.processor.h/.cpp`）执行业务，Runtime 管本功能调度和启停，Transport 管网络与 SDK，不反向依赖业务。禁直接引 `middleware/`。
- 管理服务和后台处理器各自负责业务、授权和事务，同层只用公开接口。非模板实现放 `.cpp`，域内私有声明用 `.internal.h`。`entity`、`types`、`config`、`protocol` 无 I/O，不引实现。中间件只管请求横切逻辑，`utils/` 无状态、无业务依赖。
- **单向依赖 `features/` → `modules/`**：仅可直接引用模块的 `.entity.h` 和 `.service.h`，同 Worker 可调用模块公开 Service。`modules/` 禁直接或间接依赖 `features/`，同 Worker 调用后台能力仅经 `use_worker_state` 绑定的 `*Port` 或 DB/Redis；跨 Worker、进程仅经 DB/Redis。
- 共享消息与端口归 `common/<领域>/*.message.h` 和 `*.port.h`，通用信封、版本、键、频道、Stream 和锁 ID 只定义一次。`common/` 不放实体、运行对象、查询或业务实现。

## Worker 与 C++20

- **Share-Nothing**：Service、Collector 两类 Worker，同类对等，无特殊编号。连接终身归接入 Worker，独占客户端、会话、缓存、订阅、UUID 和任务状态。禁跨 Worker 共享可变状态、回调、转交连接或改派同类工作。无全局 SIP；ZLMediaKit 结果归发起 Worker。
- 同 Worker 按语义复用池和订阅，隔离普通命令、阻塞读取与 Pub/Sub。无连接任务按最近截止时间唤醒，认领者完成，幂等覆盖重启和过期回收；禁周期扫描、重复执行和无关唤醒。
- 模块禁自建线程或执行器。阻塞或重计算经 `ruvia::blocking_pool`，只传独立数据或不可变快照，池满返 `503`。队列先占槽再移动负载。
- 启动失败逆序回滚。**停准入 → 排空或取消 → 等待在途任务 → 释放依赖**。独立 Collector 在所属循环等 `shutdown()` 再关线程，禁析构阻塞 Worker。
- 仅真挂起用 `ruvia::task<T>`，无保活或语义差异直接返回内层任务。冷任务须拥有数据，`this`、引用、闭包和视图不保活。逃逸 lambda 禁默认捕获；借用由 `task_group` / `capability_scope` 跟踪至结束。
- 明确回调归属、执行上下文和解绑语义；一次性回调先摘槽再调用，重入销毁后禁访宿主。Worker 局部不用锁或原子；跨线程明确同步关系，锁不跨挂起点，可能重入的操作放锁外。
- 头文件自包含，私有实现留 `.cpp`。RAII 独占用值或 `unique_ptr`，`shared_ptr` 仅用于跨异步状态或不可变快照。观察用引用或指针。在途 I/O 宿主地址稳定，成员视图仅从左值借用，缓冲区变更后重取。
- 协议按字段宽度、字节序和编码处理。先验界再运算或窄化，整字段解析检查终点。增量解析保留偏移，按到达量扩容，限制分片和队列总量。超时用 `steady_clock`，分块不延长总截止时间。
- 区分正常进度、畸形输入与系统失败。不可恢复状态置毒至重置或断连。禁吞异常、静默回退、把取消或存储失败当成功或缺席。异常不穿过 C SDK 边界，错误限流上报，日志脱敏。

## 数据与通信

- PostgreSQL/TimescaleDB 和 Redis 映射归所属业务。跨域复用的表描述符放在 `modules/<所属模块>/*.tables.entity.h`，只声明映射，不依赖业务代码。其他模块只能复用公开表描述符，私有表、投影、原生 SQL、Lua Hash 和缓存留在所属模块/功能的 `.entity.h`。每张表只定义一份 `RUVIA_DB_ENTITY`。使用 Ruvia 公开 ORM/Query/Schema，SQL 参数化，无法表达时在实体处说明缺口。
- **事务内只等待本事务的数据库操作**，不读外部缓存，不持锁等设备、Redis 或 HTTP。可靠外部动作先持久化标识和待办，提交后按同一标识执行与恢复。落库后再确认或通知。缓存隔离租户、资源、权限和查询条件，撤权立即失效。
- `service/config/schema.cpp` 从 `0001_initial` 起只追加迁移，不改历史、不漏已应用 ID、不清生产数据。运行策略启动时持锁按实际状态调整，不写迁移历史。枚举按文本，元数据匹配物理列。按设备时区入库，数据库和 API 统一 UTC，时间列用 `TIMESTAMPTZ`。
- Redis Lua 首写前验证输入、键类型和配额，保留 TTL、重试与确认。Pub/Sub 显式区分逻辑库；回执、终端和串口用专属频道。先确认订阅再请求或查快照，断线按持久结果、序号与确认恢复。
- 固定结构用 Model，按协议和校验差异分型，仅动态内容用动态 JSON。可选不等于可空，默认值只补缺失；PATCH 用 `is_present` / `is_null` 区分不改和清空。
- 管理 API：认证 → `PermissionMiddleware<"权限码">` → 模型校验 → Service 复核资源、租户、共享授权和状态。不放宽组合权限或专用授权。中间件最多调用一次 `next`；Controller 在模型存活时 `c.json(model)`，流提交后不再响应第二次。
- 严验 UTF-8、路径和 URL，拒绝逃逸、NUL 和二次编码。仅受信代理下从右向左取首个不可信来源。凭据常量时间比对，跨源重定向不转发令牌或 Cookie。
- 查询和操作结果走 HTTP，实时变化走 SSE，串口、终端和固件分块用专用 WebSocket。长连接建连鉴权，期间复核并处理撤权。
- **每页最多一条活跃 SSE，前后端禁业务轮询。** 仅实时视图订阅，切换先退旧，关闭即释放。首订一次快照；按真实事件和实体 ID 增量查询、更新对应缓存，同批合并，连续数据保序背压。注释心跳不查业务。
- 仅断线或失败后有界退避重连，显示状态、允许手动重试，保留操作身份。恢复时补遗漏或发一次恢复快照，不定时重订阅或刷新缓存。

## 前端与设备

- `web/pages/<模块>/` 以 `index.tsx` 为入口，页面私有组件、校验、状态协调和业务计算分别放 `components/`、`schemas/`、`hooks/`、`logic/`。API 管 HTTP/SSE，Service 管操作与 TanStack Query，跨模块只用公开 service/types。Zustand 管客户端状态，Zod 校验。认证刷新由 Service 注入请求层。生成代码只读。
- 布局、主题、`FormModal` 和 `useTableScrollY` 遵循 [DESIGN](DESIGN.md)，禁全局覆盖组件样式。表单仅打开时重置并初始化一次，编辑中不因异步数据重填，`afterClose` 清理。提交绑定 `confirmLoading`，写入等待关联缓存刷新，受控操作失败回滚。
- [Windows 客户端](clients/windows/README.md) 含 `modbus_server`：WinUI 仅经控制器和 IPC 调用服务。会话、加密存储、隧道适配分离。构建、测试和安装统一用 CMake。[VPN](docs/vpn.md) 断开或撤销回收地址，复用前移除旧 Peer，释放失败保留重试身份，迟到请求不得影响新连接。
- 保持第三方与 EdgeNode `0.3.70` 协议、API、配置、任务和升级路径。移除兼容须迁移测试通过、有兼容窗口且用户明确批准。固件升级用有界分块并支持断点续传。

## 验证与交付

- 测试按 `tests/{unit,web,integration,fixtures}/<领域>/` 组织。通过公开接口在最低可观察层验证行为。缺陷先复现再回归，覆盖失败与资源回收，隔离数据和端点。禁测实现、接线、mock 回声或仅不抛；源码检查仅限架构边界。存储与消息用真实后端。

| 改动 | 验收 |
|---|---|
| 纯文档 | `git diff --check`，核对链接、路径与命令。 |
| 服务端 | LF、clang-format 21 `--dry-run --Werror`、Release 零警告构建、`ctest --test-dir build --output-on-failure` 单测和相关集成。内存与并发按风险选 ASan/UBSan 或 TSan。 |
| 前端与契约 | `bun run typecheck`、`bun run lint`、`bun run format:check`、`bun test`、`bun run build`，修改文件过 Biome。 |
| 页面与权限 | 真实浏览器验证窄屏、滚动、表单不回弹；网络和服务端记录验证单 SSE、空闲、增量和恢复。逐路由测未登录、无权、授权、撤权和越权。 |
| Windows 与 CI | 服务、WinUI、Modbus 构建自检与安装升级留存；核对缓存键和制品路径。 |

- 按[构建指南](docs/build.md)和 [CI](.github/workflows/build.yml) 执行。本地产物与临时文件只放根 `build/`，CI 用 `build/ci/`。Bun 冻结锁文件，vcpkg 固定基线，FetchContent 固定提交或归档 SHA256。Ruvia 固定正式版和归档 SHA256，只用公开 API。
- [README](README.md) 只写当前使用与部署入口，区分 POSIX 与 PowerShell/MSVC；专项细节归 [docs/](docs/)。凭据不入库、日志、文档或制品。
- 如实报告验证和未覆盖项，性能注明输入、构建与基线。发布须双平台服务端构建测试、Windows 客户端构建通过，可执行文件和同级 `web/` 来自同一提交。
- 验证后用仓库账户、简短英文仅提交推送本任务改动。禁强推或擅动 Tag/Release；未核对流水线注明“CI 未核对”。
