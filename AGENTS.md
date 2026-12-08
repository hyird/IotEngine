# AGENTS.md

默认中文沟通与文档，路径、命令、代码与标识符保留原文；用户最新明确要求优先。
按重要性降序定义全局**核心准则与分层**、**并发与生命期**、**C++20 与协议**、**数据与消息契约**、**HTTP/SSE/WS 与安全**、**前端/客户端/固件**及**验证与交付**，不作记事本。使用与部署入口归 `README.md`（遵守 §7 规范），前端视觉系统见 `DESIGN.md`，专项协议与构建细节见 `docs/`，排版以根 `.clang-format` 与 `biome.json` 为准。
维护本指南时，把新规则并入同一主题，不按增补时间另设章节。

## 按任务查入口

先读对应模块的公开声明与一个真实调用方，再看验证该行为的测试；不要从示例或旧实现反推未写明的生命周期保证。

| 任务 | 先读 | 在哪里验证 |
| :--- | :--- | :--- |
| 管理 API、权限、SSE 与数据访问 | `service/modules/`、`service/middleware/`、`service/common/` | `tests/*-http*-integration.ts`、`tests/*-orm-integration.ts` |
| 协议采集、Worker 与后台任务 | `service/features/`、`docs/mqtt.md`、`docs/native_points.md` | `ctest` 协议/运行时单测、`tests/collector-*-integration.ts` |
| EdgeNode 接入、固件与 GB28181 | `service/features/edge/`、`service/features/gb28181/`、`docs/edge_*.md` | `tests/edge-*.ts`、`tests/gb*.ts` |
| VPN Hub 与 Windows 客户端 | `service/features/vpn/`、`docs/vpn.md`、`clients/windows/README.md` | `tests/vpn-*.ts`、`tests/windows-*.ts`、`tests/client-architecture-test.ts` |
| 前端页面、表单与视觉系统 | `DESIGN.md`、`web/pages/`、`web/components/` | `bun run typecheck/lint/format:check/build`、`tests/*-test.ts(x)` |
| 构建、迁移与依赖 | `docs/build.md`、`service/config/schema.cpp`、`.github/workflows/build.yml` | `cmake --build build`、`ctest`、`tests/entity-schema-audit.ts` |

## 1. 核心准则与分层边界

### 工程准则

- **优先级与改动纪律**：**正确性与并发安全第一，其次长期可维护性，最后实测性能**；上下文可推导时直接执行，仅实质性歧义问一必要问题；改前查 `git status` 保留用户及并行任务改动，禁回退或夹带无关修改；按实际行为与端到端链路验收，不以命名、目录或仅编译通过代替。
- **少即是多与单一主链**：只为现有调用方与明确需求设计，至少两处真实复用才抽象。**禁过度包装**（无不变量的透传壳、单字段薄封装、预设扩展点/配置项/可插拔接口、单用法泛型/策略层、无状态包装、伪异步/伪事务、仅为假设扩展抽虚接口/工厂）与**禁炫技**（优先最直接的值语义、具体类型与显式循环，不滥用模板元编程、非必要堆分配/`std::function` 或无实测证据的无锁原子）。同类能力统一入口、主链与生命周期，共同逻辑仅留一份权威实现，禁复制、平行分叉、兼容开关与内部代次后缀；同阶段可安全复用的计算与 I/O 只获取一次，不跨状态变化、一致性边界或生命周期盲目缓存，也不破坏重试与取消语义。
- **契约稳定与原子迁移**：重构保持外部 API、协议、权限码、DTO、表名、历史迁移、产品及安装身份（确需改变外部契约须单独定义并验证迁移方案）；移动、改名、删除须一次迁完调用、装配、构建、检查、测试与文档，删前确认无用途，不留旧实现、别名、转发头、兼容旁路、空目录或占位文件。
- **三阶段前移与 Fail-Closed**：固定映射与常量约束前移至编译期检查；启动配置整体验证通过后再接入流量；热更新配置行 **Prepare-Commit**（先解析、校验完整候选值再原子替换，非法/篡改值报错并保持旧状态，禁当作缺失回退默认值）；权限、归属或消息边界不明时 Fail-Closed。

### 技术栈、目录布局与文件白名单

- **技术栈与产物隔离**：后端 C++20 + Ruvia，媒体面 ZLMediaKit（C SDK `mk_api`），前端 React 19 + Ant Design + Tailwind CSS 4 + Bun，数据库 PostgreSQL/TimescaleDB，消息与协调 Redis；源码、依赖、生成产物分离（`web/generated/` 只读禁手改），临时脚本、日志与测试数据统一放根 `build/`，禁入业务目录或占 `/tmp`。

```text
service/
├── modules/<module>/        # 管理 API 与业务操作；system/<module>/ 为系统管理
├── features/<feature>/      # 后台任务、设备协议、消息消费
│   └── <component>/         # 独立协议、传输或运行职责子组件，最多一级
├── common/                  # 无 I/O 公共契约、消息格式、键名与同进程能力端口（`*Port`），无子目录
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

### 模块划分与跨层隔离

- **模块归属与拆合信号**：按实际业务归属划分（同业务页面与接口归同模块，无菜单功能归所属业务，禁按 URL 分层、建空镜像目录、建无独立职责分组或平行业务层；私有实现留本模块，确有跨模块复用才提取，共享目录不收页面业务或归属未定代码）。`common/` 禁放运行对象、业务校验、业务实现或隐式身份生成；`middleware/` 不持运行时、业务存储或跨层调用；`utils/` 不引业务代码。文件拆分以独立职责、状态机或依赖传染为信号，不设行数阈值（巨文件与碎片壳文件同罪；单实现细节留原处，常规改动总共同修改的薄文件优先合并）。

```mermaid
flowchart LR
    web["web/pages (service / types / schema)"] -->|"HTTP / SSE / WS"| ctrl["modules/*.controller + middleware"]
    ctrl --> ms["modules/*.service"]
    ms --> me["modules/*.entity"]
    rt["features/*.runtime"] --> ft["transport / protocol / config"]
    rt --> fs["features/*.service"]
    fs --> fe["features/*.entity"]
    ms -. "仅经 service/common 契约/Port + DB / Redis" .- fs
```

| 调用方 | 允许依赖 |
| :--- | :--- |
| 页面 (`web/pages`) | 所属 `service`、`types`、`schema`，其他模块公开的 `service`、`types`，公共 UI 与状态接口 |
| `controller` | 所属 `service`、`types`，`middleware`（禁跨模块引他模块 `service`/`types`/`entity`） |
| `runtime` | 所属 `service`、`protocol`、`transport`、`config`（禁直接引他 feature 实现） |
| `service` | 所属 `entity` 与 `types`、同层公开接口、`common`（含能力 `*Port`）与 `utils`（禁跨层引对侧 `.entity.h`；同层同表按 §4 复用所属组件公开实体，`features` 禁引 `middleware`） |
| `entity`、`types`、`config`、`protocol` | 无 I/O 类型与工具（禁传递包含实现头或含 `co_await`） |
| `transport` | 协议类型、网络、第三方 SDK（不反向引 `service`/`runtime`/`controller`） |
| `server.cpp` | 公开装配入口 |

- **跨层隔离硬约束**：依赖无环，不访他组件内部状态，公共代码不反向依赖业务或页面。Controller 管管理请求接入，Transport 管设备协议接入（使用 Ruvia 唯一路由注册入口，不复制协议判断），Runtime 驱动连接与任务，Service 管业务与数据库操作（不接管生命周期，模块内禁自建线程/`io_context`/`event_loop_pool`）。`modules` 与 `features` 互不直接 `#include` 或直接调用：同 Worker 进程内的跨域协作只能通过 `service/common/` 中的无 I/O 契约端口（`*Port`，由 `server.cpp` 在 `use_worker_state` 装配绑定）或 DB/Redis 通信，跨 Worker/跨进程仅经 Redis 消息或数据库（不借全局对象、静态单例或绕过边界的私有回调直调）；双方共享的消息格式、Redis 键名与 Stream、任务投递契约、advisory lock ID 及版本仅在 `service/common/` 对应分域契约头定义一次，禁重复字面量。前端会话状态仅负责读写，认证刷新归所属 Service 并在应用入口注入请求层。

## 2. Worker 并发、生命期与内存安全

### Share-Nothing Worker 模型

```mermaid
flowchart LR
    sw["Service Worker (管理 API / 业务，独占循环、DB、Redis 与缓存)"] <-->|"Redis 专属频道 / Stream + 作用域 Pub/Sub"| cw["Collector Worker (GB28181 SIP / 采集，独立 redis_client)"]
    sw <-->|"独立拥有数据 / 快照"| bp["ruvia::blocking_pool"]
    cw <-->|"媒体控制与状态归发起 Worker"| zlm["ZLMediaKit (mk_api 运行时)"]
```

- **完全对等与连接亲和**：进程仅有 Service Worker 与 Collector Worker 两类，同类 Worker 装配、注册、职责与流程完全一致，仅编号与实际持有连接不同（禁 `workers.front()`、固定下标或 Worker 0 特殊职责，无全局 SIP 运行时）。各 Worker 独占组件、DB/Redis 连接（独立 Collector 用 `redis_client(event_loop, redis_config)`）、网络连接、缓存、会话、订阅、定时器、独立持有的 UUID 与任务状态。连接自接入至关闭全归原 Worker；禁共享可变对象、跨 Worker 调用/回调/内存转发/连接转交，不按设备 ID、哈希、分片、轮询改派或借 Redis/数据库转交同类 Worker 工作。ZLMediaKit 可有独立运行时与 SDK 线程，但业务状态与异步结果归发起 Worker（其他 SDK 全局资源隔离障碍须记录并解决）。
- **无连接任务认领与有序收尾**：无连接任务由认领者完成，以事务与幂等防重，覆盖重启、缩容、异常退出与过期清理；到期任务按最近截止时间唤醒并认领，不固定周期扫描或在每个 Worker 重复执行。按「停准入 → 排空或取消 → 等待在途任务结束 → 释放依赖」收尾；独立 Collector 在所属 `event_loop` 等待 `shutdown()` 后再关线程，禁析构内阻塞 Worker 或线程自 `join()`。运行状态归所属 Runtime；公共工具只收显式状态，进程身份在装配时生成并注入。

### 所有权、移动语义与借用期限

- **所有权与传参表达**：所有权直接由类型表达，禁隐式借用或口头约定：
  - **独占**：默认按值拥有或 `std::unique_ptr`（优先 `std::make_unique`）；接管独占权按值收 `unique_ptr<T>` 或值对象再移动。
  - **共享**：`std::shared_ptr`（优先 `std::make_shared`）仅限跨异步共享状态块或 `shared_ptr<const T>` 不可变快照；`std::weak_ptr` 仅破循环或弱观察（`lock()` 后判空）；**禁为观察引入或传递智能指针**。
  - **非拥有借用**：只读/观察收 `T&`/`const T&`/`T*`/`string_view`/`span`；不可空不重绑用引用，仅可空、置空、解绑或 C 边界用裸指针（禁 `optional<reference_wrapper<T>>`）；仅需重绑智能指针本身才收 `unique_ptr<T>&`/`shared_ptr<T>&`。
- **RAII 与对象生存期**：优先 Rule of Zero（自定义或删除任一特殊成员即核对其余五项）；禁业务裸 `new`/`delete` 与 `malloc`/`free`。文件、套接字、SDK 句柄取得后在下一次可能失败操作前立即交容器、`unique_ptr` 或 RAII 守卫（保证多步构造中途抛错逆序回滚）；可移动独占句柄不可复制且移后置空；在途 I/O 引用宿主地址时完成前禁移动或销毁宿主；C 数组用 `vector`/`array`，联合体访问前须在生存期，原位替换禁先析构再抛错留空槽。需报告失败的 `commit`、`flush`、`join` 显式执行，析构负责释放且不抛异常。
- **移动语义与自别名**：底层不抛的移动构造/移动赋值标（条件）`noexcept`；自定义拷移赋值须**自赋值与自移动安全**并返回 `T&`；移后对象须保持可安全析构与重赋值有效态（除非契约明示置空，移后禁续读）。**禁对 `const` 对象调用 `std::move`**；NRVO 直接写 `return value;`（禁 `return std::move(local)`）；仅通用引用用 `std::forward` 且不重复消费。输入可能引用目标存储时先构独立缓冲或保存值/偏移再修改存储，同数组用索引/偏移（跨对象指针作差非可移植保证）；禁依赖未指定实参求值顺序或同调用既移走又读移前状态。
- **视图借用、C 字符串边界与范围循环**：只读连续切片用 `std::string_view`/`std::span<const T>` 并**按值传递**；引用、指针、迭代器、视图与动态 JSON 视图均不保活，**禁返回局部对象指针、引用或指向局部数据的视图**；扩容、擦除或复用缓冲区后重取；返回成员视图的访问器只接受左值宿主，临时容器作输入仅限同步消费。`memcpy`/`memcmp`/`string_view(const char*)` 零长时亦禁传空指针。**`string_view::data()` 不保证末尾 `'\0'`**（C API 支持长度时传指针+长度，只收零结尾串时复用 `c_str()` 或边界构造副本；若嵌入 NUL 会改变字段含义，首次接收外部文本即拒绝）。**范围循环先绑定拥有者**：C++20 中 `for (auto x : make_owner().view())` 不延长宿主寿命，须写 `for (auto owner = make_owner(); auto x : owner.view())`。

### 协程、并发同步与调度

- **协程寿命与反过度包装**：仅真异步挂起返 `ruvia::task<T>`，纯计算/解析/校验保持同步，不把单次挂起前后的小辅助拆碎协程；无局部跨挂起保活且不改异常/取消语义的透传直接 `return inner();`（**禁无意义 `co_return co_await` 套娃**）；同步就绪快路径优先不先起协程帧；`co_await` 不卸载阻塞。**成员协程不保活 `this`**，引用参数不取得所有权，lambda 按值捕获也不保活闭包；可能稍后才被等待的冷任务须在返回前取得所需数据所有权，复杂异步流程用按值接参的具名协程，确需借用时用 `ruvia::task_scope` / `ruvia::operation_scope` 跟踪并等结束后再销毁或复用资源。**逃逸（异步/留存/跨线程）lambda 禁默认捕获 `[&]`/`[=]`**（防隐式捕获 `this` 或悬垂引用，须显式捕获并拥有化）。
- **回调契约与防重入**：新增回调入口须写清由谁持有、在哪个执行上下文调用、一次性还是持续订阅；一次性回调在调用用户代码前从槽位摘下；持久订阅明示解绑后已排队回调是否仍交付；取消请求不等于回调已退出，观察对象须活到最后一次可能访问结束。若回调可同步关闭会话，先摘除注册并在栈上快照完成所需数据，回调返回后禁访可能已销毁的宿主；成员按析构逆序声明（取消解链放末位）。
- **线程、锁、原子与条件变量**：线程优先 `std::jthread` 且禁随意 `detach()`；单线程 Worker 或无共享状态内禁滥用 `mutex`/`atomic`。互斥锁与所护数据同域声明并注明关联，用 `std::scoped_lock`/`std::unique_lock` 管锁（禁裸 `lock`/`unlock`，多锁同时获取或固定加锁顺序防死锁）；共享非原子须明示 happens-before（`relaxed` 限纯计数，发布/消费标志须 `release`/`acquire` 配对）。**线程互斥锁严禁跨越可能挂起的 `co_await`**；锁内只更新状态或 `std::exchange` 取出对象，可能重入的 SDK/用户回调、移动与析构一律解锁后执行，同线程唤醒延至下轮循环防栈递归。**条件变量等待状态，不等待通知**：用同一互斥锁读写谓词并调 `cv.wait(lock, pred)`；多次等待共用超时预算时先算截止点用 `wait_until`，不让虚假唤醒重置预算。
- **卸载与背压**：确需卸载阻塞或 CPU 密集任务时经 `ruvia::blocking_pool` 只传独立拥有的数据或不可变快照，结果回所属 Worker 消费，禁传连接、事务或可变业务对象。有界队列先取得槽位再移动负载；若队满允许重试，拒绝投递必须把完整负载留给调用方。

## 3. 代码风格、C++20 规范与设备协议

### 命名、排版与编译防火墙

- **命名与排版**：名称直指对象、职责和动作，不重复上下文；禁含糊缩写、`handle`/`process`/`doWork` 等泛称及混合无关职责的 `Manager`/`Helper`/`Processor`/`Data`（行业术语、框架约定与第三方源码保持原样）。目录用小写 `snake_case`，文件用职责前缀（如 `device.service.h`、`device.api.ts`，禁 `service.h`/`runtime.h` 等裸名、混合大小写和连字符）。C++20 以 `clang-format 21` 与根 `.clang-format`（`ColumnLimit: 0`）格式化：类型 `PascalCase`、函数与变量 `camelCase`、常量 `kPascalCase`、数据成员尾下划线 `_`、命名空间 `service::<component>`、宏 `ALL_CAPS`；前端由 Biome 格式化与检查。
- **头文件、ODR 与跨平台零警告**：统一 `#pragma once`；`#include` 全部位于文件头，`.cpp` 首条先含对应声明头，其余按标准库 `<...>` → `<ruvia/...>` → 仓库根相对路径 `"service/..."` 分组，一文件只承载一职责单元（禁文件中段追加 include 与实现）。头文件自包含，不依赖预编译头、包含顺序或 `using namespace`，禁匿名命名空间；第三方实现头能留 `.cpp` 就不暴露（`unique_ptr` 独占前置声明不完整类型时将调用删除器的特殊成员定义放到能看到完整类型的 `.cpp`）。优先类内方法，仅留必要 `inline`，模板不重复标注，`.cpp` 私有实现入匿名命名空间（协程测试夹具入具名测试命名空间）；影响公开类型布局或头内定义的宏须在 CMake target 与使用方一致。兼容 Linux（Clang/musl）与 Windows x64（MSVC `/utf-8` 静态 CRT），系统调用差异优先在平台适配层消化，不轻易让上层业务接口按 OS 分叉；`(std::max)` 加括号防宏污染、`<cctype>` 先转 `unsigned char`，自有目标保持 CI `-Werror` 零警告且禁大范围 `#pragma` 压制告警；注释只写不变量、所有权、协议条款或平台差异（编译器扩展/ABI 隔离在平台边界并说明条件）。

### 类型设计、C++20 边界与 API 契约

- **类不变量与继承**：有不变量用 `class` 封装私有状态，无不变量纯数据聚合用 `struct`；构造即建立不变量，禁二段 `init()`（显式启停 Runtime/宿主除外）；单参构造与转换运算符（含 `operator bool`）默认 `explicit`；成员就地默认初始化，构造初始化列表顺序与声明顺序严格一致且优先于构造体赋值；对称二元运算符写成非成员/友元。业务对象与配置优先具体值类型与 `final`（禁深层继承）；多态基类析构为 `public virtual` 或 `protected` 非虚且删公开拷移防切片，派生重写恰标 `override`/`final` 之一（不重复 `virtual`），构造/析构禁调虚函数，虚函数禁改默认参数；互斥状态各有不同负载用显式底层 `enum class` 或 `std::variant` 表达（不靠多个可矛盾布尔值拼状态）。
- **不可变、`auto`、容器与哈希**：局部变量、引用/指针目标及不改逻辑状态的成员函数默认 `const`（`mutable` 仅限锁/缓存等物理状态且 `const` 成员访问须线程安全）。变量延迟到有初值处声明并初始化，优先 `{}` 防窄化；`auto` 适于右侧明示类型/冗长迭代器/结构化绑定，只读借用写 `const auto&`，公开函数返回类型明写契约，避 `auto x{v}` 与代理类型（`vector<bool>`）泄露。优先连续容器 `vector`/`array`，删除元素用 `std::erase`/`std::erase_if`；`ranges` 视图防范临时范围 `dangling`、单遍 `input_range` 二次遍历与有状态视图并发误用，热路径禁多层惰性 `views`。模板用 `concept`/`requires` 表达语义约束（不为单一实现引入模板层），转发引用构造排除 `same_as<remove_cvref_t<U>, Self>` 防抢占拷移，禁向 `namespace std` 添加声明/重载（标准许可特化如 `std::hash` 除外）。**哈希服从相等语义**：凡 `equal(a, b)` 为真，哈希必同（含异构查找），`string_view` 作驻留键期间底层字节须存活且不可改写。
- **调用方接口契约**：廉价只读值（标量、`string_view`、`span`、小句柄）按值传，其余只读 `const T&`，修改 `T&`，接管所有权按值或 `&&`；优先直接返回值（多值用命名聚合 `struct`）避出参；禁无语义裸 `bool` 标志或同型多参并列（改 `enum class`/强类型/指定初始化聚合）；同一 API 家族不混用“修改自身”与“返回副本”。

| C++20 类别 | 推荐用法 | 禁止与受限边界 |
| :--- | :--- | :--- |
| **属性与关键字** | 查询/解析标 `[[nodiscard]]`、多字段用指定初始化、`switch` 穿透必标 `[[fallthrough]]` | 无需编译期求值禁硬标 `constexpr`；可能分配或外抛禁盲标 `noexcept` |
| **类型与转换** | 显式底层 `enum class`、`using`、`static_cast`/`bit_cast`/`memcpy`、可变参数模板/`span` | 禁 C++20 Modules、虚继承、业务 `dynamic_cast`、裸 `enum`、`<regex>`、`typedef`、C 强转、`const_cast` 去真常量、`reinterpret_cast` 类型双关、C 可变参数 `...`/`va_list`、VLA/`alloca` |

### 错误边界与异常安全

- **反过度检查与契约优先**：外部不可信输入仅在信任边界**校验一次**，随即以强类型或类不变量固化；内部调用链按契约信任前置条件，不重复解析、判空、查界、加锁或堆砌无恢复能力的 `try`/`catch`；**严禁用防御性静默返回、回退默认值或宽泛 `catch (...)` 掩盖调用方契约违约**。
- **错误分流、传播与异常安全**：区分流式正常推进（需更多输入/背压）、对端畸形/超限输入（按值或协议错误返回，禁吞 `bad_alloc`）与系统/存储异常；异常禁作控制流，按值抛、按 `const&` 捕，只在能恢复、补上下文或转换外部错误契约的边界捕获（重抛写 `throw;` 禁 `throw e;` 防切片；跨线程/协程错误交接用 `std::exception_ptr`；资源不足、取消和存储失败不得转成“未找到”或成功；对端正常断开、排空或停机属正常结束，真实异常必须上报）。所有变更至少提供基本异常保证，关键多步变更行 **Prepare-Commit-Cancel** 强保证，不可回滚状态机失败置毒至 `reset()`/断连，析构、释放、`swap` 与停止回调禁外抛。
- **异步结果与 C/系统边界**：交付异步结果区分「工作已完成」与「业务成功」（如 `run_blocking` 按结果分支处理或直接 `take_value()`，不先判错再捕重抛）。原生系统调用报错时紧邻按约定取 POSIX `errno`、Winsock `WSAGetLastError()` 或 Win32 `GetLastError()` 再记日志或清理；C++ 异常不得穿过 C SDK 回调边界，失败须按回调契约返回并上报。

### 整数、流式协议、配额与时钟

- **整数安全与数值解析**：长度、计数、偏移和时长先在原始数值域校验再窄化或转无符号；**禁有符号与无符号整数直接混合比较或算术**（用 `std::cmp_less` 等 `<utility>` 安全比较或校验后统一类型）；有符号溢出、除零与越界移位（负位移或 `>= 位宽`）均为 UB，须先验界或用饱和算术；浮点窄化前比原值上下界，外部整数转 `enum class` 先验合法集再 `static_cast`，纯 ASCII 判定/转换禁依赖全局 `std::locale`。**`std::from_chars` 区分前缀与完整字段**：要求整字段为数字时须同时检查 `ptr == last` 与 `ec`，`result_out_of_range` 不更新目标值。
- **设备协议与流式输入**：按协议版本区分收发义务，不能仅因本端不发送某合法形式就拒收；外部二进制格式按字段宽度、字节序和编码读写，不把 C++ 结构体内存（含填充）当报文。增量解析区分需更多输入、合法结束与畸形输入，保存解析偏移不重扫已有前缀；不可恢复的失败按协议重置或断连，不带残缺状态解析下一帧。
- **配额与时钟**：拼接前验 `used <= limit` 与 `delta <= limit - used`；按实际到达量扩容，不按对端声明长度一次分配；限制留存分片与队列总量，内层解码不得放宽外层预算。协议计算需参考时间时由调用方传入；本进程超时和退避用 `steady_clock`，正延迟低精度转换向上取整 `ceil`，分块到达只刷新空闲超时不延长总截止时间；持久化时间戳与跨进程期限按各自协议表示。

## 4. 数据访问、迁移与消息契约

- **实体映射与归属**：PostgreSQL/TimescaleDB、Redis ORM 及持久化映射（含只读、联表、投影、原生 SQL、Redis 业务记录、声明式 Lua Hash 脚本与缓存）集中在所属 `<name>.entity.h` 且必需唯一，准确覆盖对象、类型、主键、空值与默认值并实际用于查询、映射或写入，禁以裸表名、列名字符串拼装业务查询绕过实体定义；同层同表复用所属组件公开实体（不复制不寄放），`modules` 与 `features` 各自维护映射不共享 ORM；区分实体、DTO、协议与消息，队列、锁、通知不伪装成表；ORM 无法表达时在实体文件定义实际映射，记录具体缺口、调用及保留原因。
- **事务、一致性与缓存隔离**：使用固定版本 Ruvia 公开 ORM、Query、Schema API，SQL 输入参数化并保持事务、锁顺序与幂等语义；**数据库事务内只等待该事务所需数据库操作，严禁持事务或行锁等待设备应答、Redis 回执或第三方 HTTP**（外部动作需可靠重试时在事务内持久化操作标识与待办状态，提交后执行并按同一标识恢复）；入队不等于落库，必要持久化完成后才确认消息或发送通知，缓存不得掩盖数据库失败；事务内读取必须反映本事务写入，不以事务外缓存代替；缓存键覆盖租户、资源、权限范围及查询条件，权限变更后不得靠旧缓存继续授权。
- **Redis 写入与通道**：Lua 脚本先校验所有可能使后续写入失败的输入、键类型与配额，再执行首个写命令（脚本原子执行不等于出错自动回滚）；保留过期、重试与确认语义。RPC 回执、终端与串口帧走操作或连接的专属频道，业务变化频道只承载实体变更；共享 Pub/Sub 频道显式携带实际逻辑数据库作用域（`SELECT` 不隔离 Pub/Sub）；订阅确认后再发请求或查快照，断线从持久结果、序号与确认恢复。
- **迁移与时间契约**：迁移统一放 `service/config/schema.cpp`，全新安装基线仅 `0001_initial`，后续变更追加迁移，已执行迁移 SQL 严禁改写（重建基线前须备份并校验结构，生产切换不清空业务数据）；迁移历史表只记录 schema 迁移且每次迁移计划须覆盖全部已应用 id，`device_data` 存储策略等运行时配置不写迁移历史，启动时在持锁事务中按实际状态比对调整；枚举按文本读写，物理类型与历史默认值归迁移，`db_column_options` 的 `enum_name_`、`default_expression_` 准确描述现状，补充元数据不改历史迁移或实际列类型；数据库及连接使用 UTC，时间列用 `TIMESTAMPTZ`（设备时间按其 `timezone` 入库，API 统一输出 UTC）。
- **Ruvia Model 正交契约**：DTO、实体、校验、数据库约束一致；`RUVIA_OPTIONAL_FIELD` 仅允许字段缺失，允许 `null` 须显式 `RUVIA_NULLABLE`，`RUVIA_DEFAULT` 只作用于缺失可选字段（显式 `null` 不应用默认值）；`PATCH` 用 `is_present`、`is_null` 区分不修改与清空，不重新解析原文；固定结构请求、配置、消息与状态使用 `types.h` 或公共消息契约 Model（多协议配置分别建模，经 `parse_json<T>` / `from_json<T>` 校验后以 `to_json` 或已校验 `view()` 入库，请求 Model 能直接供 Service 使用时不保留重复中间 struct）；仅运行时动态键名、任意 JSON 值或未知字段保留需求才用 `json_value`、`json_object`（动态业务约束归 Service，`parse_json` / `from_json` 不替代路由校验）。

## 5. HTTP、SSE、WebSocket 与安全契约

### 协议分工与控制器契约

| 场景 | 方式 |
| :--- | :--- |
| 查询 / 创建与执行 / 更新 / 删除 | `GET` / `POST` / `PUT`、`PATCH` / `DELETE` |
| 登录、认证刷新、上传 | 各自明确的 HTTP 接口 |
| 设备、运行状态、告警等实时变化 | SSE |
| 串口、终端、固件分块的双向流 | 专用 WebSocket |

- **控制器与响应契约**：不设统一业务 WebSocket，不把 `GET` 改为 SSE；用户操作直接返回 HTTP 结果不等待 SSE 回执，配置、表单详情、选项、历史记录及用户资料走 HTTP。Controller 接收类型化参数并调用所属 Service，字段校验直接绑定 `types.h` 请求模型（创建与更新约束不同时分别建模，跨字段与数据库规则归 Service）；普通 handler 返回 `ruvia::task<ruvia::http_response>` 并在模型所属内存作用域内通过 `c.json(model)` 显式序列化，Service 返回 `ruvia::task<Model>` 或 `ruvia::task<void>`，响应明确状态码与业务结果。
- **中间件与响应提交**：每层中间件对一次请求至多调用一次 `next`，已拒绝请求直接返回不再分发；SSE 响应提交或 WebSocket 升级后，失败按流或会话契约收尾，不再构造第二个 HTTP 响应。

### 权限与安全基线

- **鉴权与数据范围**：自有管理 API 路由声明绑定 `service::middleware::PermissionMiddleware<"权限码">`（认证 → 权限 → 模型校验 → 业务调用）；接口权限不替代 Service 对资源归属、租户、数据范围、共享授权及状态的校验，多权限或条件权限不得简化为宽松的单权限。SSE、WebSocket 建连时校验权限，连接期间复核事件查询与命令执行权限并处理撤销；权限改动逐路由验证未登录、无权限、合法权限、权限撤销与数据越权；第三方接口、固件和专用令牌保持各自授权契约。
- **边界防护、凭据与过载**：路径/URL 歧义输入 Fail-Closed（拒无根路径、点段逃逸、空字节、二次编码）；来源地址或协议影响鉴权、审计时仅在明确受信代理下右向左取首不可信跳；携凭据的出站请求不得把令牌或 Cookie 随跨源重定向发给新目标；凭据常量时间比对、日志脱敏、严格 UTF-8 校验（Windows 严格宽化与 `FormatMessageW`）；未捕获异常限流归并上报，阻塞池满返 `503`。

### 事件驱动推送与禁轮询

- **事件触发与单页单 SSE**：只由真实业务事件触发（写入提交成功、设备数据或状态变化、权限变化），携带受影响实体标识，订阅方只查询推送受影响数据（无变化不发事件、不重复快照；首次订阅发一次初始快照，断线恢复补发遗漏或发一次恢复快照；高频事件合并同批变化，连续数据保证顺序与背压，不静默丢必须交付数据）。新增订阅须明确实时展示需求与事件来源，只订阅当前视图所需数据，调试、日志、进度视图关闭后立即取消订阅。每页最多一条活跃 SSE（页面内组件、弹窗、抽屉共享连接，按事件类型分发并只更新对应 TanStack Query 缓存——指标变化只更指标，配置或分组变化才更列表；无实时需求页面及公共布局不建 SSE，末个实时视图关闭即释放；订阅范围随查询条件变化先退旧订再按新条件重建）。
- **心跳、重连与清理**：只在连接真正结束或失败后有界退避重连，正常连接不设空闲重连定时器（保活只发 SSE 注释心跳，不携业务数据、不触发查询或缓存更新）；SSE 断线时立即显示连接状态并允许手动重试（重连不等同业务失败，不丢已接受操作跟踪身份），取消订阅、离开页面、退出登录或断线时清理所属 Worker 资源。
- **严禁业务轮询**：前端禁 `refetchInterval`、`setInterval`、递归 `setTimeout`、定时重订阅、定时缓存失效或重挂载，SSE 失败也不降级轮询（页面进入、筛选、分页、手动刷新及写入成功后按需刷新除外）；服务端不为生成事件定时查询比较全量/增量差异。

## 6. 前端、客户端与固件兼容

### 前端架构、表单与布局（`web/`）

| 用途 | 前端工具 |
| :--- | :--- |
| 服务端状态 / 客户端状态 / 校验 | TanStack Query / Zustand / Zod |
| 虚拟列表 / 拖拽排序 | `@tanstack/react-virtual` / `@dnd-kit` |

- **工程与样式边界**：锁定 Bun（`bun install --frozen-lockfile`，升级用最新稳定版，删除前核对源码、构建与运行用途）；selector、Hook 默认值、effect 依赖保持引用稳定，路由提供友好错误兜底；视觉色板、排印与动效遵循 `DESIGN.md`，`web/styles/index.css` 只含框架导入、层声明与主题变量，主题走 Ant Design（`web/config/theme.ts`）或 Tailwind 配置，禁加组件覆盖样式。
- **表单生命周期与防回弹**：弹窗只在打开边沿（`open: false → true`）或命令式打开入口先 `resetFields()` 再初始化一次（禁在 `useEffect` 依赖易变内联 props、异步列表或 SSE 对象时反复重置编辑中表单，也不在 `afterOpenChange(true)` 延迟或重复回填）；关闭或保存成功后只在 `afterClose` 清理 `editing` 与重置表单（禁与 `setOpen(false)` 同帧清空导致退场闪回），提交期间绑定 `confirmLoading`；写入型 Mutation 完成后等待关联 `invalidateQueries` 刷新再结束，拖拽排序、即时开关与 SSE 受控控件在服务端确认前保留待确认状态（失败回滚）。
- **弹窗与表单布局**：表单统一用 `FormModal`（默认宽 `720px`、最大高 `min(720px, 90dvh)`，短表单自适应高度，长表单标题与操作区固定、内容独立滚动，调用方 `styles` 优先默认值，标签纵排；含代码编辑器等宽内容弹窗按需放宽单列展示，抽屉内弹窗显式传高于抽屉的 `zIndex`）；必填项（含提交时 Zod 校验）在 `Form.Item` 标注 `required` 或 `rules`（禁 `<Input>` 挂原生 HTML `required`），多列字段用 `grid-cols-1 gap-x-4 sm:grid-cols-2` 仅设水平间距避免叠加下边距，单位统一用 `suffix`，辅助说明归 `extra`/`tooltip`，多选长列表设 `maxTagCount="responsive"`，禁使用已废弃 Ant Design 属性（`destroyOnClose`、`bordered`、`valueStyle`）。
- **页面布局与滚动**：左侧树导航或筛选、右侧平面表格，`PageContainer` 主体弹性纵排且滚动区与表格容器用 `min-h-0 flex-1` 承接避免顶部提示条裁切底部；表头与 `footer` 分页固定，主表滚动高度由 `useTableScrollY` 自适应（禁硬编码 `calc(100vh - ...)` 与多重嵌套滚动，验证窄屏与横滚）；虚拟列表切换数据后重测并恢复滚动位置，指标卡片统一用 CSS Grid。

### Windows 客户端与 EdgeNode 固件

- **Windows 客户端（`clients/windows/`）**：UI 经控制器与注入接口调用连接能力，只依赖 IPC，不导入服务或 WireGuard 运行对象（自有头文件依赖无环，`modbus_server/winui` 亦不引服务/运行/存储/传输头）；连接 Service 管理会话、状态、撤销恢复与重试，状态存储负责持久化与加密，WireGuard 适配负责隧道与密钥，状态文件与隧道生命周期归服务；平台适配用 HTTP/JSON 与 SSE 并守禁轮询，共享代码限实际复用的产品与 IPC 契约及文本、文件、加密基础操作。依赖、构建、测试、安装包（含 `modbus_server`）统一经 CMake 管理（禁留 `.ps1` 构建脚本），实现变更同步更新原生服务与 WinUI 构建，保持产品、服务、IPC、凭据及安装身份；VPN 断开、注销、删除、撤销后回收地址，重连优先复用空闲地址（已撤销 Peer 不占地址池，复用前在 Hub 移除旧 Peer，释放失败保留重试身份，迟到请求不影响新连接）。
- **EdgeNode 固件兼容**：通信与协议规则对第三方接口及已部署 EdgeNode 固件保持兼容，保留 `0.3.70` 协议、API、配置、任务与升级路径（移除兼容路径须有测试通过的迁移方案、兼容窗口及用户明确批准）；固件升级使用 WebSocket 分块流式传输（限制块大小并支持断点续传）；协议兼容不豁免代码结构与依赖边界规则。

## 7. 验证、测试准入与交付

### 验证矩阵

| 改动范围 | 必须验证 |
| :--- | :--- |
| 文档 | `git diff --check` 与链接/命令核对 |
| 前端与契约 | `bun run typecheck`、`bun run lint`、`bun run format:check`、`bun test`（`tests/*-test.ts(x)`）、`bun run build`、修改文件的 Biome 格式检查 |
| 后端构建与测试 | 本地只用根 `build/`、CI 用 `build/ci/`；LF 行尾、`clang-format --dry-run --Werror`、`Release` 构建、CTest 单元测试与相关集成测试（`ctest --output-on-failure`） |
| 页面与实时通信 | 真实浏览器验证实际页面、窄屏、滚动与防回弹；网络记录及服务端查询/事件证据核验每页活跃 SSE `<= 1`、空闲无业务查询与重复推送、单项变更只更相关缓存、断线不轮询且恢复完整 |
| Windows 客户端与 CI | `clients/windows` 及 `modbus_server` CMake 构建与自检（含升级留存测试）、`.github/workflows/build.yml` 工作流、缓存键与制品路径 |
| C++ 合规与性能 | 内存/并发缺陷记录触发条件、失效前置条件与可观察后果并按风险选 ASan/UBSan 或 TSan；性能结论注明输入、构建配置与比较基线（微基准不代端到端吞吐或延迟） |

### 测试准入

- **断言原则**：通过公开接口在能观察契约的最低层断言结果；并行测试隔离数据、频道与监听端点，不依赖执行顺序或抢占固定端口（协议固定端口或全局状态变更单独隔离）。缺陷先复现再回归，平台特有缺陷在受影响平台验证。重构缺少测试的旧实现时，先识别需保留的可观察行为（输入→输出、失败时机、资源归还），已有断言能区分就复用，确有缺口再补公开契约测试，不把偶然内部顺序固化为新契约。禁用源码文本代替运行行为测试，禁测私有实现、单纯接线、mock 回声、同义反复、偶然默认值或仅“不抛异常”，不跨层重复同一断言。

| 允许类别 | 范围与门槛 |
| :--- | :--- |
| **架构与边界守卫** | `architecture-test.cpp`、`client-architecture-test.ts`：目录/文件白名单、无环包含、跨层隔离、存储归属、禁私有执行器 |
| **编译期契约** | 仅对明确承诺的接口用 `static_assert`（如拒绝从临时宿主取得成员视图）；不固定偶然的 `sizeof`、具体返回类型或当前重载集合 |
| **协议与纯逻辑单测** | 报文分帧、数值/配额边界、置毒重置、纯计算与前端状态契约 |
| **运行时与生命周期单测** | 启停回滚、调度、取消、超时；覆盖正常结束、异常与取消后的资源回收 |
| **真实后端与进程集成** | `*-integration.ts`：真实 PG/TimescaleDB、Redis、MQTT 与进程验证事务及失败回滚可见状态、迁移、幂等、Lua 原子背压、HTTP/SSE/WS 与权限撤销，不复测底层解析细则 |
| **客户端与安装包自检** | Windows IPC 边界、服务升级留存与安装包生命周期 |

### 工具链、交付与 `README.md` 规范

- **验收与 Git 交付**：如实区分已验证、未覆盖和失败项，验收同时检查实体遗漏、无用声明、职责混放、跨层引用、依赖环、生成产物及无用文件。Git 用仓库账户与简短英文提交，每轮验证后仅提交推送本任务改动（禁强推或擅动 Tag/Release），推送后未核对远端流水线须标明“CI 未核对”；可执行文件与同级 `web/` 同版本交付（静态资源与固件由后端从 `web/` 托管），凭据禁写入提交、制品、日志或文档。
- **工具链与依赖锁定**：工具链以 `.github/workflows/build.yml` 为准，缓存区分平台、架构、编译器与依赖输入（CI 以 `mise` 管理的 `cross-tools/clang-cross` `x64-linux-musl` + `ccache` 构建测试 Linux 服务端，以 Visual Studio 2026 MSVC `x64-windows-static` 构建测试并打包 Windows 服务端，同时构建 `clients/windows` 安装包；发布须双平台服务端构建与测试、Windows 客户端构建全通过且制品来自同一提交）。Ruvia 固定正式发布版本与归档 SHA256，升级全项目同步迁移公开 API，禁引 `detail`、过渡宏或兼容包装（公开 API 无法表达的需求先列明契约与能力缺口再定方案）；第三方依赖统一由根 `vcpkg.json` 管理（固定 `builtin-baseline`，overlay 放 `ports/vcpkg/`），vcpkg 未收录的 Ruvia、ZLMediaKit、nanopb、faac 等由 CMake `FetchContent` 固定完整提交或归档 SHA256。
- **`README.md` 内容规范**：`README.md` 只作项目使用与部署入口——系统定位、核心组成（`service`、`web`、`clients/windows`、EdgeNode）、前置条件（C++20、vcpkg、Bun、PostgreSQL/TimescaleDB、Redis）、最短启动命令（严格区分 Linux POSIX shell 与 Windows PowerShell/MSVC，不混用环境语法）、`.env.example` 关键配置引导及 `docs/` 导航（专项细节放 `docs/` 不重复展开，不是接口手册、数据库字典或完整功能清单）。只描述当前已实现且可验证行为，不收录规划特性、未经验证兼容性或性能结论、内部架构与工程规范（归 `AGENTS.md`）、模块文件清单、变更流水、排障调优记录、逐项 bug 修复说明及真实凭据或内部环境地址。编译选项、命令、环境变量、默认值、端口、target 与路径以 `CMakeLists.txt`、`vcpkg.json`、`package.json`、`.env.example` 和 `.github/workflows/build.yml` 为单一事实源，仅当改动影响环境准备、构建启动、部署交付或顶层组件入口时同步更新并核对命令与相对链接（不得以“同步文档”为由追加细节）。
