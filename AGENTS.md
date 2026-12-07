# AGENTS.md

默认中文沟通与文档，路径、命令、代码与标识符保留原文；用户最新明确要求优先。
按重要性降序定义全局**核心准则与分层**、**并发与生命期**、**C++20 与协议**、**数据与消息契约**、**HTTP/SSE/WS 与安全**、**前端/客户端/固件**及**验证与交付**，不作记事本。使用与部署入口归 `README.md`（遵守 §7 规范），前端视觉系统见 `DESIGN.md`，专项协议与构建细节见 `docs/`，排版以根 `.clang-format` 与 `biome.json` 为准。

## 1. 核心准则与分层边界

- **优先级与改动纪律**：**正确性与并发安全第一，其次长期可维护性，最后实测性能**；上下文可推导时直接执行，仅实质性歧义问一必要问题；改前查 `git status` 保留用户及并行任务改动，禁回退或夹带无关修改；按实际行为与端到端链路验收，不以命名、目录或仅编译通过代替。
- **少即是多与单一主链**：只为现有调用方与明确需求设计，至少两处真实复用才抽象，禁预设扩展点、配置项或可插拔接口；同类能力统一入口、主链与生命周期，共同逻辑仅留一份权威实现，禁复制、薄包装或转发；同阶段可安全复用的计算与 I/O 只获取一次，不跨状态变化、一致性边界或生命周期盲目缓存，也不破坏重试与取消语义。
- **契约稳定与原子迁移**：重构保持外部 API、协议、权限码、DTO、表名、历史迁移、产品及安装身份（确需改变外部契约须单独定义并验证迁移方案）；移动、改名、删除须一次迁完调用、装配、构建、检查、测试与文档，删前确认无用途，不留旧实现、别名、转发头、兼容旁路、空目录或占位文件。
- **三阶段前移与 Fail-Closed**：固定映射与常量约束前移至编译期检查；启动配置整体验证通过后再接入流量；热更新配置行 **Prepare-Commit**（先解析、校验完整候选值再原子替换，非法/篡改值报错并保持旧状态，禁当作缺失回退默认值）；权限、归属或消息边界不明时 Fail-Closed。
- **技术栈与目录布局**：后端 C++20 + Ruvia，媒体面 ZLMediaKit（C SDK `mk_api`），前端 React 19 + Ant Design + Tailwind CSS 4 + Bun，数据库 PostgreSQL/TimescaleDB，消息与协调 Redis；源码、依赖、生成产物分离（`web/generated/` 只读禁手改），临时脚本、日志与测试数据统一放根 `build/`，禁入业务目录或占 `/tmp`。

```text
service/
├── modules/<module>/        # 管理 API 与业务操作；system/<module>/ 为系统管理
├── features/<feature>/      # 后台任务、设备协议、消息消费
│   └── <component>/         # 独立协议、传输或运行职责子组件，最多一级
├── common/                  # 无 I/O 公共契约、消息格式与键名，无子目录
├── config/                  # 进程配置与数据库迁移（schema.cpp）
├── middleware/              # 认证、权限、日志、请求校验横切逻辑
├── utils/                   # 无业务归属的无状态工具
└── server.cpp               # 唯一公开装配与生命周期入口
web/
├── pages/<module>/          # 页面业务模块（仅许 components/、schemas/ 私有子目录）
├── components/ layouts/ routes/ providers/ store/ hooks/
├── config/ types/ lib/ utils/ styles/ public/
└── generated/               # 协议与前端生成代码（只读，禁止手改）
clients/windows/             # Windows 原生服务、WinUI 客户端、modbus_server/ 及安装工程
ports/  docs/  tests/  .github/workflows/  build/
```

- **模块划分与拆合信号**：按实际业务归属划分（同业务页面与接口归同模块，无菜单功能归所属业务，禁按 URL 分层、建空镜像目录、建无独立职责分组或平行业务层；私有实现留本模块，确有跨模块复用才提取，共享目录不收页面业务或归属未定代码）。`common/` 禁放运行对象、业务校验、业务实现或隐式身份生成；`middleware/` 不持运行时、业务存储或跨层调用；`utils/` 不引业务代码。文件拆分以独立职责、状态机或依赖传染为信号，不设行数阈值（巨文件与碎片壳文件同罪；单实现细节留原处，常规改动总共同修改的薄文件优先合并）。

| 文件 | 范围 | 职责 |
| :--- | :--- | :--- |
| `<name>.entity.h` | `modules`、`features` | 有数据访问时必需且唯一；持久化映射范围与同表复用规则见 §4 |
| `<name>.service.h` (`.cpp`) | `modules`、`features` | 业务规则、业务权限、查询、写入、事务 |
| `<name>.types.h` | `modules`、`features` | DTO、请求模型及字段校验、领域值、内部状态；无 I/O |
| `<name>.error.h` | `modules`、`features` | 稳定业务错误定义 |
| `<name>.controller.h` | `modules` | 管理 API 的路由、参数、中间件与响应 |
| `<name>.runtime.h` (`.cpp`) | `features` | 启停、调度、消费、生命周期 |
| `<name>.config.h` | `features` | 配置类型、解析、默认值；无业务数据库访问 |
| `<name>.protocol.h` (`.cpp`) | `features` | 编解码、帧解析、协议状态；无数据库或网络 I/O |
| `<name>.transport.h` (`.cpp`) | `features` | 网络、设备协议接入端点、SDK 适配；无业务数据库访问 |
| `<name>.proto` | `features` | Protobuf 消息 schema |
| `index.tsx` / `components/*.tsx` | `web/pages` | 页面入口与模块私有 UI 组件 |
| `<name>.types.ts` / `.schema.ts` / `schemas/*.schema.ts` | `web/pages` | 类型与 DTO / 请求与表单校验 |
| `<name>.api.ts` | `web/pages` | HTTP 客户端、请求地址与 SSE 接入 |
| `<name>.service.ts` | `web/pages` | 业务操作、查询、服务端缓存 |

> `service`、`runtime`、`protocol`、`transport` 与 `service/config/schema.cpp` 按需配同名 `.cpp`；禁白名单外变体（`repository`、`queries`、`helper`、私有 `common`、多 `service` 变体）及后端模块/子组件私有子目录。

```mermaid
flowchart LR
    web["web/pages (service / types / schema)"] -->|"HTTP / SSE / WS"| ctrl["modules/*.controller + middleware"]
    ctrl --> ms["modules/*.service"]
    ms --> me["modules/*.entity"]
    rt["features/*.runtime"] --> ft["transport / protocol / config"]
    rt --> fs["features/*.service"]
    fs --> fe["features/*.entity"]
    ms -. "仅经 service/common 契约 + DB / Redis" .- fs
```

| 调用方 | 允许依赖 |
| :--- | :--- |
| 页面 (`web/pages`) | 所属 `service`、`types`、`schema`，其他模块公开的 `service`、`types`，公共 UI 与状态接口 |
| `controller` | 所属 `service`、`types`，`middleware`（禁跨模块引他模块 `service`/`types`/`entity`） |
| `runtime` | 所属 `service`、`protocol`、`transport`、`config`（禁直接引他 feature 实现） |
| `service` | 所属 `entity` 与 `types`、同层公开接口、`common` 与 `utils`（`features` 禁引 `middleware`） |
| `entity`、`types`、`config`、`protocol` | 无 I/O 类型与工具（禁传递包含实现头或含 `co_await`） |
| `transport` | 协议类型、网络、第三方 SDK（不反向引 `service`/`runtime`/`controller`） |
| `server.cpp` | 公开装配入口 |

- **跨层隔离硬约束**：依赖无环，不访他组件内部状态，公共代码不反向依赖业务或页面；Controller 管管理请求接入，Transport 管设备协议接入（使用 Ruvia 唯一路由注册入口，不复制协议判断），Runtime 驱动连接与任务，Service 管业务与数据库操作（不接管生命周期，模块内禁自建线程/`io_context`/`event_loop_pool`）。`modules` 与 `features` 互不引用或直接调用，只通过 Redis 消息或数据库交互（不借共享层、回调、全局对象或装配入口绕过）；双方共享的消息格式、Redis 键名与 Stream、RPC 请求与回执、advisory lock ID 及版本仅在 `service/common/` 对应分域契约头定义一次，禁重复字面量。前端会话状态仅负责读写，认证刷新归所属 Service 并在应用入口注入请求层。

## 2. Worker 并发、生命期与内存安全

```mermaid
flowchart LR
    sw["Service Worker (管理 API / 业务，独占循环、DB、Redis 与缓存)"] <-->|"Redis 专属频道 / Stream + 作用域 Pub/Sub"| cw["Collector Worker (GB28181 SIP / 采集，独立 redis_client)"]
    sw <-->|"独立拥有数据 / 快照"| bp["ruvia::blocking_pool"]
    cw <-->|"媒体控制与状态归发起 Worker"| zlm["ZLMediaKit (mk_api 运行时)"]
```

- **Share-Nothing Worker 模型**：进程仅有 Service Worker 与 Collector Worker 两类，同类 Worker 装配、注册、职责与流程完全一致，仅编号与实际持有连接不同（禁 `workers.front()`、固定下标或 Worker 0 特殊职责，无全局 SIP 运行时）。各 Worker 独占组件、DB/Redis 连接（独立 Collector 用 `redis_client(event_loop, redis_config)`）、网络连接、缓存、会话、订阅、定时器、独立持有的 UUID 与任务状态。连接自接入至关闭的解析、执行、SDK 调用与响应全归原 Worker；禁共享可变对象、跨 Worker 调用、回调、内存转发或连接转交，不按设备 ID、哈希、分片、轮询改派或借 Redis/数据库转交同类 Worker 工作。ZLMediaKit 可有独立运行时与 SDK 线程，但业务状态及异步结果归发起 Worker（其他 SDK/全局资源隔离障碍须记录并解决）。
- **RAII、所有权与指针边界**：优先 Rule of Zero 与成员资源管理，禁业务裸 `new`/`delete`；文件、套接字、SDK 句柄取得后立即交 RAII 对象；可移动独占句柄不可复制且移后置空不再释放；在途 I/O 引用宿主地址时完成前禁移动或销毁宿主；仅为观察不引入 `shared_ptr`/`weak_ptr`（确有跨异步共同所有权或不可变快照才使用）；需报告失败的 `commit`、`flush`、`join` 显式执行，析构负责释放且不抛异常。
- **借用期限**：引用、观察指针、迭代器、`std::span`、`std::string_view` 与动态 JSON 视图均不保活。返回或保存视图须明确拥有者及失效操作；扩容、擦除或复用缓冲区后重取。返回成员视图的访问器只接受左值宿主；允许临时容器作输入仅限同步消费且不留存。
- **协程寿命**：成员协程不保活 `this`，引用参数不取得所有权，lambda 按值捕获也不保活闭包。可能稍后才被等待的任务，须在返回冷任务前取得所需数据的所有权，不能等协程体首次执行再复制。复杂异步流程用按值接参的具名协程；确需借用时用 `ruvia::task_scope` / `ruvia::operation_scope` 跟踪，由拥有者等待结束后再销毁或复用资源。
- **锁外挂起、防重入与自别名**：**线程互斥锁严禁跨越可能挂起的 `co_await`**；锁内只更新状态或 `std::exchange` 取出待处理对象，可能重入的 SDK/用户回调、移动与析构一律在解锁后执行；若回调可同步关闭会话，先摘除注册并在栈上快照完成所需数据，回调返回后禁访可能已销毁的宿主；成员按析构逆序声明；替换容器或缓冲区时，输入若可能引用自身，先保存所需值或偏移再修改存储，同一调用不同实参不同时移动对象又读取移前状态。
- **调度与背压**：纯解析、校验与计算保持同步；`co_await` 不卸载阻塞。确需卸载时经 `ruvia::blocking_pool` 只传独立拥有的数据或不可变快照，结果回所属 Worker 消费，禁传连接、事务或可变业务对象。有界队列先取得槽位再移动负载；若队满允许重试，拒绝投递必须把完整负载留给调用方。
- **认领与收尾**：无连接任务由认领者完成，以事务与幂等防重，覆盖重启、缩容、异常退出与过期清理；到期任务按最近截止时间唤醒并认领，不固定周期扫描或在每个 Worker 重复执行。按「停准入 → 排空或取消 → 等待在途任务结束 → 释放依赖」收尾；独立 Collector 在所属 `event_loop` 等待 `shutdown()` 后再关线程，禁析构内阻塞 Worker 或线程自 `join()`。运行状态归所属 Runtime；公共工具只收显式状态，进程身份在装配时生成并注入。

## 3. 代码风格、C++20 规范与设备协议

- **命名与排版**：名称直指对象、职责和动作，不重复上下文；禁含糊缩写、`handle`/`process`/`doWork` 等泛称及混合无关职责的 `Manager`/`Helper`/`Processor`/`Data`（行业术语、框架约定与第三方源码保持原样）。目录用小写 `snake_case`，文件用职责前缀（如 `device.service.h`、`device.api.ts`，禁 `service.h`/`runtime.h` 等裸名、混合大小写和连字符）。C++20 以 `clang-format 21` 与根 `.clang-format`（`ColumnLimit: 0`）格式化：类型 `PascalCase`、函数与变量 `camelCase`、常量 `kPascalCase`、数据成员尾下划线 `_`、命名空间 `service::<component>`、宏 `ALL_CAPS`；前端由 Biome 格式化与检查。
- **头文件、ODR 与跨平台零警告**：统一 `#pragma once`；`#include` 全部位于文件头，按标准库 `<...>` → `<ruvia/...>` → 仓库根相对路径 `"service/..."` 分组，一文件只承载一职责单元（禁文件中段追加 include 与实现）；头文件直接包含自身所需声明，不依赖预编译头、包含顺序或 `using namespace`，第三方实现头能留 `.cpp` 就不暴露给调用方；优先类内方法，仅留必要 `inline`，模板不重复标注，`.cpp` 私有实现入匿名命名空间（协程测试夹具置于具名测试命名空间）；影响公开类型布局或头内定义的编译宏须在 CMake target 与其使用方保持一致；兼容 Linux（Clang/musl）与 Windows x64（MSVC `/utf-8` 静态 CRT），`(std::max)` 加括号防宏污染、`<cctype>` 先转 `unsigned char`，自有目标保持 CI `-Werror` 零警告；注释只写不变量、所有权、协议条款或平台差异（编译器扩展/ABI 隔离在平台边界并说明条件，不当作 C++20 保证）。
- **C++20 类型设计与错误边界**：业务对象与配置优先具体值类型与 `final`（禁深层继承）；互斥状态若各有不同负载用 `enum class` 与明确状态转换或 `std::variant` 表达（不靠多个可矛盾布尔值拼状态）；模板用 `concept`/`requires` 表达实际操作要求，不为单一实现引入模板层；查询与解析标 `[[nodiscard]]`，多字段聚合优先指定初始化，禁 C++20 Modules、业务 `dynamic_cast`、C 强转、`typedef`、VLA/`alloca`。区分流式正常推进（需更多输入/背压）、对端畸形/超限输入（按值或协议错误返回，禁吞 `bad_alloc`）与系统/存储异常；异常禁作控制流，只在能恢复、补上下文或转换外部错误契约的边界捕获（资源不足、取消和存储失败不得转换成“未找到”或成功；对端正常断开、排空或停机属正常结束，真实异常必须上报，不得静默吞掉）；原生系统调用报错时先按约定取 POSIX `errno`、Winsock `WSAGetLastError()` 或 Win32 `GetLastError()` 再记日志或清理；C++ 异常不得穿过 C SDK 回调边界，失败须按回调契约返回并上报。
- **设备协议与流式输入**：按协议版本区分收发义务，不能仅因本端不发送某合法形式就拒收。外部二进制格式按字段宽度、字节序和编码读写，不把 C++ 结构体内存（含填充）当报文。增量解析区分需更多输入、合法结束与畸形输入；保存解析偏移，不重扫已有前缀；不可恢复的失败按协议重置或断连，不带残缺状态解析下一帧。
- **配额与时钟**：长度、计数、偏移和时长先在原始数值域校验，再窄化或转无符号；拼接前验 `used <= limit` 与 `delta <= limit - used`。按实际到达量扩容，不按对端声明长度一次分配；限制留存分片与队列总量，内层解码不得放宽外层预算。协议计算需要参考时间时由调用方传入；本进程超时和退避用 `steady_clock`，分块到达只刷新空闲超时，不延长总截止时间；持久化时间戳与跨进程期限按各自协议表示。

## 4. 数据访问、迁移与消息契约

- **实体映射与归属**：PostgreSQL/TimescaleDB、Redis ORM 及持久化映射（含只读、联表、投影、原生 SQL、Redis 业务记录、声明式 Lua Hash 脚本与缓存）集中在所属 `<name>.entity.h` 且必需唯一，准确覆盖对象、类型、主键、空值与默认值并实际用于查询、映射或写入，禁止以裸表名、列名字符串拼装业务查询绕过实体定义；同层同表复用所属组件公开实体（不复制不寄放），`modules` 与 `features` 各自维护映射不共享 ORM；区分实体、DTO、协议与消息，队列、锁、通知不伪装成表；ORM 无法表达时在实体文件定义实际映射，记录具体缺口、调用及保留原因。
- **事务、一致性与缓存隔离**：使用固定版本 Ruvia 公开 ORM、Query、Schema API，SQL 输入参数化并保持事务、锁顺序与幂等语义；**数据库事务内只等待该事务所需数据库操作，严禁持事务或行锁等待设备应答、Redis 回执或第三方 HTTP**（外部动作需可靠重试时在事务内持久化操作标识与待办状态，提交后执行并按同一标识恢复）；入队不等于落库，必要持久化完成后才确认消息或发送通知，缓存不得掩盖数据库失败；事务内读取必须反映本事务写入，不以事务外缓存代替；缓存键覆盖租户、资源、权限范围及查询条件，权限变更后不得靠旧缓存继续授权。
- **Redis 写入与通道**：Lua 脚本先校验所有可能使后续写入失败的输入、键类型与配额，再执行首个写命令；脚本原子执行不等于出错自动回滚。保留过期、重试与确认语义。RPC 回执、终端与串口帧走操作或连接的专属频道；业务变化频道只承载实体变更。共享 Pub/Sub 频道显式携带实际逻辑数据库作用域（`SELECT` 不隔离 Pub/Sub）；订阅确认后再发请求或查快照，断线从持久结果、序号与确认恢复。
- **迁移与字段契约**：迁移统一放 `service/config/schema.cpp`，全新安装基线仅 `0001_initial`，后续变更追加迁移，已执行迁移 SQL 严禁改写（重建基线前须备份并校验结构，生产切换不清空业务数据）；迁移历史表只记录 schema 迁移且每次迁移计划须覆盖全部已应用 id，`device_data` 存储策略等运行时配置不写迁移历史，启动时在持锁事务中按实际状态比对调整；枚举按文本读写，物理类型与历史默认值归迁移，`db_column_options` 的 `enum_name_`、`default_expression_` 准确描述现状，补充元数据不改历史迁移或实际列类型；数据库及连接使用 UTC，时间列用 `TIMESTAMPTZ`（设备时间按其 `timezone` 入库，API 统一输出 UTC）。
- **Ruvia Model 正交契约**：DTO、实体、校验、数据库约束一致；`RUVIA_OPTIONAL_FIELD` 仅允许字段缺失，允许 `null` 须显式 `RUVIA_NULLABLE`，`RUVIA_DEFAULT` 只作用于缺失可选字段（显式 `null` 不应用默认值）；`PATCH` 用 `is_present`、`is_null` 区分不修改与清空，不重新解析原文；固定结构请求、配置、消息与状态使用 `types.h` 或公共消息契约 Model（多协议配置分别建模，经 `parse_json<T>` / `from_json<T>` 校验后以 `to_json` 或已校验 `view()` 入库，请求 Model 能直接供 Service 使用时不保留重复中间 struct）；仅运行时动态键名、任意 JSON 值或未知字段保留需求才用 `json_value`、`json_object`（动态业务约束归 Service，`parse_json` / `from_json` 不替代路由校验）。

## 5. HTTP、SSE、WebSocket 与安全契约

| 场景 | 方式 |
| :--- | :--- |
| 查询 / 创建与执行 / 更新 / 删除 | `GET` / `POST` / `PUT`、`PATCH` / `DELETE` |
| 登录、认证刷新、上传 | 各自明确的 HTTP 接口 |
| 设备、运行状态、告警等实时变化 | SSE |
| 串口、终端、固件分块的双向流 | 专用 WebSocket |

- **权限校验与代理安全**：自有管理 API 路由声明绑定 `service::middleware::PermissionMiddleware<"权限码">`（认证 → 权限 → 模型校验 → 业务调用）；接口权限不替代 Service 对资源归属、租户、数据范围、共享授权及状态的校验，多权限或条件权限不得简化为宽松的单权限。SSE、WebSocket 建连时校验权限，连接期间复核事件查询与命令执行权限并处理撤销。权限改动逐路由验证未登录、无权限、合法权限、权限撤销与数据越权；第三方接口、固件和专用令牌保持各自授权契约。来源地址或协议影响鉴权、审计时仅采信明确受信代理的转发头；携凭据的出站请求不得把令牌或 Cookie 随跨源重定向发给新目标。
- **控制器与响应契约**：不设统一业务 WebSocket，不把 `GET` 改为 SSE；用户操作直接返回 HTTP 结果不等待 SSE 回执，配置、表单详情、选项、历史记录及用户资料走 HTTP。Controller 接收类型化参数并调用所属 Service，字段校验直接绑定 `types.h` 请求模型（创建与更新约束不同时分别建模，跨字段与数据库规则归 Service）；普通 handler 返回 `ruvia::task<ruvia::http_response>` 并在模型所属内存作用域内通过 `c.json(model)` 显式序列化，Service 返回 `ruvia::task<Model>` 或 `ruvia::task<void>`，响应明确状态码与业务结果。
- **中间件与响应提交**：每层中间件对一次请求至多调用一次 `next`；已拒绝请求就直接返回，不再分发。SSE 响应提交或 WebSocket 升级后，失败按流或会话契约收尾，不再构造第二个 HTTP 响应。
- **事件驱动推送与 SSE 生命周期**：只由真实业务事件触发（写入提交成功、设备数据或状态变化、权限变化），携带受影响实体标识，订阅方只查询推送受影响数据（无变化不发事件、不重复快照；首次订阅发一次初始快照，断线恢复补发遗漏或发一次恢复快照；高频事件合并同批变化，连续数据保证顺序与背压，不静默丢必须交付数据）。新增订阅须明确实时展示需求与事件来源，只订阅当前视图所需数据；调试、日志、进度视图关闭后立即取消订阅。每页最多一条活跃 SSE（页面内组件、弹窗、抽屉共享连接，按事件类型分发并只更新对应 TanStack Query 缓存——指标变化只更指标，配置或分组变化才更列表；无实时需求页面及公共布局不建 SSE，末个实时视图关闭即释放；订阅范围随查询条件变化先退旧订再按新条件重建）。只在连接真正结束或失败后有界退避重连，正常连接不设空闲重连定时器（保活只发 SSE 注释心跳，不携业务数据、不触发查询或缓存更新）；SSE 断线时立即显示连接状态并允许手动重试（重连不等同业务失败，不丢已接受操作跟踪身份），取消订阅、离开页面、退出登录或断线时清理所属 Worker 资源。
- **严禁业务轮询**：前端禁 `refetchInterval`、`setInterval`、递归 `setTimeout`、定时重订阅、定时缓存失效或重挂载，SSE 失败也不降级轮询（页面进入、筛选、分页、手动刷新及写入成功后按需刷新除外）；服务端不为生成事件定时查询比较全量/增量差异。

## 6. 前端、客户端与固件兼容

| 用途 | 前端工具（`web/`） |
| :--- | :--- |
| 服务端状态 / 客户端状态 / 校验 | TanStack Query / Zustand / Zod |
| 虚拟列表 / 拖拽排序 | `@tanstack/react-virtual` / `@dnd-kit` |

- **前端工程与样式边界**：锁定 Bun（`bun install --frozen-lockfile`，升级用最新稳定版，删除前核对源码、构建与运行用途）；selector、Hook 默认值、effect 依赖保持引用稳定，路由提供友好错误兜底；视觉色板、排印与动效遵循 `DESIGN.md`，`web/styles/index.css` 只含框架导入、层声明与主题变量，主题走 Ant Design（`web/config/theme.ts`）或 Tailwind 配置，禁加组件覆盖样式。
- **表单生命周期与防回弹**：弹窗只在打开边沿（`open: false → true`）或命令式打开入口先 `resetFields()` 再初始化一次（禁在 `useEffect` 依赖易变内联 props、异步列表或 SSE 对象时反复重置编辑中表单，也不在 `afterOpenChange(true)` 延迟或重复回填）；关闭或保存成功后只在 `afterClose` 清理 `editing` 与重置表单（禁与 `setOpen(false)` 同帧清空导致退场闪回），提交期间绑定 `confirmLoading`；写入型 Mutation 完成后等待关联 `invalidateQueries` 刷新再结束，拖拽排序、即时开关与 SSE 受控控件在服务端确认前保留待确认状态（失败回滚）。
- **弹窗与表单布局**：表单统一用 `FormModal`（默认宽 `720px`、最大高 `min(720px, 90dvh)`，短表单自适应高度，长表单标题与操作区固定、内容独立滚动，调用方 `styles` 优先默认值，标签纵排；含代码编辑器等宽内容弹窗按需放宽单列展示，抽屉内弹窗显式传高于抽屉的 `zIndex`）；必填项（含提交时 Zod 校验）在 `Form.Item` 标注 `required` 或 `rules`（禁 `<Input>` 挂原生 HTML `required`），多列字段用 `grid-cols-1 gap-x-4 sm:grid-cols-2` 仅设水平间距避免叠加下边距，单位统一用 `suffix`，辅助说明归 `extra`/`tooltip`，多选长列表设 `maxTagCount="responsive"`，禁使用已废弃 Ant Design 属性（`destroyOnClose`、`bordered`、`valueStyle`）。
- **页面布局与滚动**：左侧树导航或筛选、右侧平面表格，`PageContainer` 主体弹性纵排且滚动区与表格容器用 `min-h-0 flex-1` 承接避免顶部提示条裁切底部；表头与 `footer` 分页固定，主表滚动高度由 `useTableScrollY` 自适应（禁硬编码 `calc(100vh - ...)` 与多重嵌套滚动，验证窄屏与横滚）；虚拟列表切换数据后重测并恢复滚动位置，指标卡片统一用 CSS Grid。
- **Windows 客户端（`clients/windows/`）**：UI 经控制器与注入接口调用连接能力，只依赖 IPC，不导入服务或 WireGuard 运行对象（自有头文件依赖无环，`modbus_server/winui` 亦不引服务/运行/存储/传输头）；连接 Service 管理会话、状态、撤销恢复与重试，状态存储负责持久化与加密，WireGuard 适配负责隧道与密钥，状态文件与隧道生命周期归服务；平台适配用 HTTP/JSON 与 SSE 并守禁轮询，共享代码限实际复用的产品与 IPC 契约及文本、文件、加密基础操作；依赖、构建、测试、安装包（含 `modbus_server`）统一经 CMake 管理（禁留 `.ps1` 构建脚本），实现变更同步更新原生服务与 WinUI 构建，保持产品、服务、IPC、凭据及安装身份；VPN 断开、注销、删除、撤销后回收地址，重连优先复用空闲地址（已撤销 Peer 不占地址池，复用前在 Hub 移除旧 Peer，释放失败保留重试身份，迟到请求不影响新连接）。
- **EdgeNode 固件兼容**：通信与协议规则对第三方接口及已部署 EdgeNode 固件保持兼容，保留 `0.3.70` 协议、API、配置、任务与升级路径（移除兼容路径须有测试通过的迁移方案、兼容窗口及用户明确批准）；固件升级使用 WebSocket 分块流式传输（限制块大小并支持断点续传）；协议兼容不豁免代码结构与依赖边界规则。

## 7. 验证、测试准入与交付

| 改动范围 | 必须验证 |
| :--- | :--- |
| 文档 | `git diff --check` 与链接/命令核对 |
| 前端与契约 | `bun run typecheck`、`bun run lint`、`bun run format:check`、`bun test`（`tests/*-test.ts(x)`）、`bun run build`、修改文件的 Biome 格式检查 |
| 后端构建与测试 | 本地只用根 `build/`、CI 用 `build/ci/`；`Release` 构建、CTest 单元测试与相关集成测试（`ctest --output-on-failure`） |
| 页面与实时通信 | 真实浏览器验证实际页面、窄屏、滚动与防回弹；网络记录及服务端查询/事件证据核验每页活跃 SSE `<= 1`、空闲无业务查询与重复推送、单项变更只更相关缓存、断线不轮询且恢复完整 |
| Windows 客户端与 CI | `clients/windows` 及 `modbus_server` CMake 构建与自检（含升级留存测试）、`.github/workflows/build.yml` 工作流、缓存键与制品路径 |
| C++ 合规与性能 | 内存/并发缺陷记录触发条件、失效前置条件与可观察后果并按风险选 ASan/UBSan 或 TSan；性能结论注明输入、构建配置与比较基线（微基准不代端到端吞吐或延迟） |

- **测试准入**：通过公开接口，在能观察契约的最低层断言结果；并行测试隔离数据、频道与监听端点，不依赖执行顺序或抢占固定端口；协议固定端口或全局状态变更单独隔离。缺陷先复现再回归；平台特有缺陷在受影响平台验证。禁用源码文本代替运行行为测试，禁测私有实现、单纯接线、mock 回声、同义反复、偶然默认值或仅“不抛异常”，不跨层重复同一断言。

| 允许类别 | 范围与门槛 |
| :--- | :--- |
| **架构与边界守卫** | `architecture-test.cpp`、`client-architecture-test.ts`：目录/文件白名单、无环包含、跨层隔离、存储归属、禁私有执行器 |
| **编译期契约** | 仅对明确承诺的接口用 `static_assert`（如拒绝从临时宿主取得成员视图）；不固定偶然的 `sizeof`、具体返回类型或当前重载集合 |
| **协议与纯逻辑单测** | 报文分帧、数值/配额边界、置毒重置、纯计算与前端状态契约 |
| **运行时与生命周期单测** | 启停回滚、调度、取消、超时；覆盖正常结束、异常与取消后的资源回收 |
| **真实后端与进程集成** | `*-integration.ts`：真实 PG/TimescaleDB、Redis、MQTT 与进程验证事务及失败回滚可见状态、迁移、幂等、Lua 原子背压、HTTP/SSE/WS 与权限撤销，不复测底层解析细则 |
| **客户端与安装包自检** | Windows IPC 边界、服务升级留存与安装包生命周期 |

- **工具链、依赖与发布交付**：如实区分已验证、未覆盖和失败项，验收同时检查实体遗漏、无用声明、职责混放、跨层引用、依赖环、生成产物及无用文件；工具链以 `.github/workflows/build.yml` 为准，缓存区分平台、架构、编译器与依赖输入（CI 以 `mise` 管理的 `cross-tools/clang-cross` `x64-linux-musl` + `ccache` 构建测试 Linux 服务端，以 Visual Studio 2026 MSVC `x64-windows-static` 构建测试并打包 Windows 服务端，同时构建 `clients/windows` 安装包；发布须双平台服务端构建与测试、Windows 客户端构建全通过且制品来自同一提交）；Ruvia 固定正式发布版本与归档 SHA256，升级全项目同步迁移公开 API，禁引 `detail`、过渡宏或兼容包装（公开 API 无法表达的需求先列明契约与能力缺口再定方案）；第三方依赖统一由根 `vcpkg.json` 清单管理（固定 `builtin-baseline`，overlay 放 `ports/vcpkg/`），vcpkg 未收录的 Ruvia、ZLMediaKit、nanopb、faac 等由 CMake `FetchContent` 固定完整提交或归档 SHA256；可执行文件与同级 `web/` 同版本交付（静态资源与固件由后端从 `web/` 托管），凭据禁写入提交、制品、日志或文档。
- **`README.md` 内容规范**：`README.md` 只作项目使用与部署入口——系统定位、核心组成（`service`、`web`、`clients/windows`、EdgeNode）、前置条件（C++20、vcpkg、Bun、PostgreSQL/TimescaleDB、Redis）、最短启动命令（严格区分 Linux POSIX shell 与 Windows PowerShell/MSVC，不混用环境语法）、`.env.example` 关键配置引导及 `docs/` 导航（专项细节放 `docs/` 不在 `README.md` 重复展开；不是接口手册、数据库字典或完整功能清单）；只描述当前已实现且可验证行为，不收录规划特性、未经验证兼容性或性能结论、内部架构与工程规范（归 `AGENTS.md`）、模块文件清单、变更流水、排障调优记录、逐项 bug 修复说明及任何真实凭据或内部环境地址；编译选项、命令、环境变量、默认值、端口、target 与路径以 `CMakeLists.txt`、`vcpkg.json`、`package.json`、`.env.example` 和 `.github/workflows/build.yml` 为单一事实源，仅当改动影响环境准备、构建启动、部署交付或顶层组件入口时才同步更新 `README.md` 并核对命令与相对链接（不得以“同步文档”为由追加细节）。
