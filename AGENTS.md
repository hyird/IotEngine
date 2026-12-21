# AGENTS.md

- 默认中文沟通与文档，路径、命令、代码和标识符保留原文。能推导就直接执行，仅实质性歧义提问。
- 改前查 `git status`，保留用户和并行任务的改动。先读公开声明、一个真实调用方及相关测试，不从示例推断生命周期。
- 使用与部署见 [README](README.md)，构建与集成环境见 [构建指南](docs/build.md)，视觉规范见 [DESIGN](DESIGN.md)，专项协议查 [docs/](docs/)。本文件只保留长期工程约束，同主题合并，不记工作日志。

## 1. 设计与分层

- **正确性与并发安全 > 长期可维护性 > 实测性能**。按变更原因划分职责，常一起改的放在一起，独立状态机或依赖边界才拆分，不按行数拆文件。
- 同类能力只留一条主链。优先具体类型、值语义和直接调用；至少两处真实复用才抽象，禁透传壳、预设扩展点、伪异步、伪事务及假设性接口或工厂。
- **先消除重复工作，再复用资源。** 同一阶段的查询、解析、编码和索引构建只做一次，不跨状态、一致性或生命周期边界缓存。新增连接池、订阅或定时任务前，先核对现有入口及按 Worker、会话、目标放大的成本。
- 固定约束编译期检查；启动配置整体验证后接流量；热更新先完整解析校验再原子替换，非法值报错并保留旧状态。外部输入在信任边界校验一次，内部按强类型和不变量调用。权限、归属、消息边界不明时拒绝。
- 重构保持 API、协议、权限码、DTO、表名、历史迁移、产品和安装身份。外部契约变更须有经验证的迁移方案。移动、改名或替换一次迁完调用、装配、构建、测试和文档，不留别名、转发头、兼容开关、代次后缀或空壳。

### 服务端边界

`service/server.cpp` 是唯一公开装配与生命周期入口。按业务归属划分，不按 URL 建镜像层。目录和文件前缀用小写 `snake_case`，文件名为 `<所属目录名>.<职责>.h`，只按需创建。白名单和包含边界见 [架构守卫](tests/architecture-test.cpp)。

| 位置 | 职责与依赖 |
|---|---|
| `modules/<模块>/`、`modules/system/<模块>/` | 管理 API。`controller` 只接路由、参数、中间件与响应，调用本模块 `service`、`types`，不引实体或其他模块实现。 |
| `features/<功能>/` | 后台任务和设备接入。独立组件最多再分一级。`runtime` 管本功能启停、调度与消费；`transport` 管网络、端点、SDK，不反向依赖业务或运行时；`protocol` 管编解码与协议状态；`config` 管配置；消息用 `<名称>.proto`。禁引 `middleware`。 |
| 两层各自所有 | `service` 管业务、授权、查询、写入和事务，可用同层公开接口；`entity` 管持久化映射；`types` 管 DTO、字段校验和领域状态；`error` 定义稳定错误。仅 `service`、`runtime`、`protocol`、`transport` 可配同名 `.cpp`。 |
| `common/` | 扁平、无 I/O。共享消息、版本、Redis 键与频道、Stream、任务契约、advisory lock ID 和能力端口 `*Port` 各定义一次。禁运行对象、业务校验和隐式身份生成。 |
| `middleware/`、`utils/`、`config/` | 分别负责请求横切逻辑、无业务依赖的无状态工具、进程配置与迁移。不在中间件放运行时、业务存储或跨层调用。 |

- 依赖无环，公共代码不反向依赖业务。`entity`、`types`、`config`、`protocol` 无 I/O，不传递包含实现头或含 `co_await`。不另建私有 `common`、`repository`、`queries`、`helper` 或多套 `service`。
- `modules` 与 `features` 禁直接或间接互引、直调。同 Worker 跨层只经 `server.cpp` 在 `use_worker_state` 绑定的 `*Port` 或 DB/Redis；跨 Worker、跨进程只经 DB/Redis。路由用 Ruvia 统一注册，不复制协议判断。

## 2. Worker、并发与生命期

- **Share-Nothing**：仅 Service Worker 与 Collector Worker 两类。同类装配、职责和流程对等，不指定 Worker 0。每个 Worker 独占事件循环上的连接、组件、DB/Redis 客户端、会话、订阅、缓存、计时器、UUID 与任务状态。进程身份由装配入口生成并注入。
- 连接从接入到关闭归原 Worker。禁跨 Worker 共享可变对象、回调、内存转发、连接转交，禁按设备、哈希、分片、轮询或借 DB/Redis 改派同类 Worker 的工作。无全局 SIP 运行时；ZLMediaKit `mk_api` 可有 SDK 线程，业务状态和异步结果仍归发起 Worker。
- 同 Worker 内按连接语义复用，不按业务模块重复建池或订阅。普通命令、阻塞读取、Pub/Sub 保持必要隔离；独立 Collector 用 `redis_client(event_loop, redis_config)`。复用不得削弱订阅确认、恢复、背压或事务隔离。
- 无连接任务按最近截止时间唤醒并认领，由认领者完成；事务和幂等覆盖重启、缩容、异常退出与过期回收。禁固定周期扫描、所有 Worker 重复执行或无关消费者陪跑。
- 模块禁自建线程、`io_context`、`worker_pool`。阻塞或 CPU 密集任务经 `ruvia::blocking_pool`，只传独立数据或不可变快照，不传连接、事务或可变业务对象；池满返 `503`。有界队列先取得槽位再移动，拒绝时保留可重试负载。
- **先停准入，再排空或取消，等待在途任务结束，最后释放依赖。** 启动失败逆序回滚；独立 Collector 在所属循环等待 `shutdown()` 后再关线程。禁析构阻塞 Worker、线程自 `join()` 或随意 `detach()`。

### 协程与回调

- 仅真异步返回 `ruvia::task<T>`。无保活、异常或取消语义差异的透传直接 `return inner();`。`co_await` 不卸载阻塞工作。
- 冷任务返回前取得所需数据所有权。成员协程不保活 `this`，引用不保活实参，按值捕获不保活协程闭包。优先按值传参的具名协程，逃逸 lambda 禁默认捕获。借用由 `task_group` / `capability_scope` 跟踪，退出前等待结束。
- 回调明确持有者、执行上下文、次数及解绑后排队事件的语义。一次性回调先摘槽再调用；可重入销毁时先快照，返回后禁访宿主。取消不等于退出，观察对象活到最后一次访问，取消注册先于依赖析构。
- Worker 局部状态不用锁或原子。跨线程用 RAII 管锁并固定锁序，**锁不跨挂起点**；只在锁内更新或摘取状态，可能重入的调用、移动和析构放锁外。同线程唤醒延至下轮，避免递归。
- 共享状态明确同步关系；`relaxed` 限纯计数，发布与消费用 `release` / `acquire` 配对。条件变量用同锁谓词，多次等待共用绝对截止时间。

## 3. C++20 与协议红线

- C++20，命名空间 `service::<component>`，类型 `PascalCase`，函数和变量 `camelCase`，成员尾 `_`，常量 `kPascalCase`，宏 `ALL_CAPS`。按根 `.clang-format` 排版，注释只写不变量、所有权、协议和平台差异。
- 头文件 `#pragma once`、自包含、无匿名命名空间，不依赖 PCH。`.cpp` 先含对应头，再按标准库、`<ruvia/...>`、`"service/..."` 分组。第三方实现头和私有实现留 `.cpp`。影响公开布局或头内定义的宏须与使用方一致。
- 默认 `final`、Rule of Zero 和 RAII。资源取得后立即交给所有者，禁业务裸 `new` / `delete`、`malloc` / `free`。独占用值或 `unique_ptr`，共享仅限跨异步状态或 `shared_ptr<const T>` 快照。观察用引用，可空或需解绑才用指针，不为观察传智能指针。
- 在途 I/O 的宿主地址保持稳定。视图、迭代器和 JSON 视图不保活；成员视图只从左值宿主取得，范围循环先绑定所有者，缓冲区变更后重取。`string_view`、`span` 按值传；C 边界用长度或零结尾副本，拒绝改变语义的嵌入 NUL，零长也不传非法空指针。
- 移动后保持可析构、可赋值；处理自赋值、自移动和输入别名。禁移动 `const`、`return std::move(local)` 或同一调用既读取又移走同一对象。对称操作、哈希与相等语义保持一致。
- 不变量用 `class`，纯数据用 `struct`；单参构造默认 `explicit`，互斥状态用显式底层 `enum class` 或 `variant`，避免裸布尔和同型多参。禁 Modules、虚继承、业务 `dynamic_cast`、`<regex>`、类型双关、C 风格强转、C 可变参数、VLA/`alloca` 和非标准 `std` 注入。
- 长度、计数、时长、移位和窄化先验界，禁有符号与无符号直接混算。整字段 `from_chars` 同查 `ec` 和终点；ASCII 不依赖 locale。二进制按协议字段宽度、字节序和编码处理，不传结构体内存。
- 增量解析区分需更多输入、背压、正常结束与畸形输入；保留偏移，按实际到达量扩容。拼接前验 `used <= limit`、`delta <= limit - used`，限制分片与队列总量，内层不得放宽预算。不可恢复失败置毒至 `reset()` 或断连。
- 进程内超时与退避用 `steady_clock`，正延迟降精度向上取整。分块只刷新空闲超时，不延长总截止时间。协议参考时间由调用方传入，持久化和跨进程期限按协议表示。
- 正常进度与缺席用值表示；畸形输入按协议报错。仅在能恢复、补上下文或转换外部契约时捕获，禁静默回退、吞 `bad_alloc` 或把取消、存储失败当成功或未找到。关键多步变更先准备再提交，失败回滚。析构和停止回调不抛，可能分配或外抛的操作不盲标 `noexcept`。
- 区分异步完成与业务成功，跨线程异常用 `exception_ptr`。系统错误立即取错误码；异常不得穿过 C SDK 回调边界。Windows 严格 UTF-8 宽化并用 `FormatMessageW`。未捕获异常限流上报，日志脱敏。

## 4. 数据与消息契约

- PostgreSQL/TimescaleDB、Redis 持久化映射集中在所属唯一 `<名称>.entity.h`，覆盖只读、联表、投影、原生 SQL、Lua Hash 和缓存。准确反映类型、主键、空值与默认值并实际用于读写。同层同表复用所属实体，跨层各自映射；队列、锁和通知不伪装成实体。
- 仅用固定版本 Ruvia 公开 ORM、Query、Schema API。SQL 参数化，不以裸表名、列名拼装业务查询绕过映射；ORM 无法表达时在实体文件说明缺口、调用和原因。
- **事务内只等待本事务需要的数据库操作。** 禁持事务或行锁等设备、Redis 回执或第三方 HTTP。可靠外部动作在事务内持久化操作标识与待办，提交后按同一标识执行、恢复。入队不等于落库，必要持久化完成后才确认或通知。
- 事务内读取反映本事务写入，不用外部缓存替代。缓存键覆盖租户、资源、权限范围及查询条件；权限变更后旧缓存不得授权，缓存不得掩盖存储失败。
- Redis Lua 首次写入前校验全部可能导致后续失败的输入、键类型和配额，脚本出错不会自动回滚。保留 TTL、重试与确认语义。Pub/Sub 频道显式带逻辑库作用域；RPC 回执、终端与串口走操作或连接专属频道。先确认订阅再请求或查快照，断线从持久结果、序号与确认恢复。
- 迁移只在 `service/config/schema.cpp` 追加，基线 `0001_initial`。禁改已执行 SQL、遗漏已应用 ID 或清空生产数据。重建基线先备份并校验结构。`device_data` 存储策略等运行配置启动时在持锁事务中按实际状态调整，不写迁移历史。
- 枚举按文本读写，`enum_name_`、`default_expression_` 如实描述物理类型和历史默认值。数据库与连接用 UTC、时间列用 `TIMESTAMPTZ`；按设备 `timezone` 入库，API 输出 UTC。
- 固定请求、配置、消息和状态用 Model，区分实体、DTO 与协议。`RUVIA_OPTIONAL_FIELD` 仅允许缺失，`null` 须 `RUVIA_NULLABLE`，`RUVIA_DEFAULT` 只处理缺失可选字段。`PATCH` 用 `is_present` / `is_null` 区分不改和清空。
- 多协议配置分别建模，`parse_json<T>` / `from_json<T>` 不替代路由和业务校验；校验后直接复用 Model、`view()` 或 `to_json`。仅动态键、任意 JSON 或需保留未知字段时用动态 JSON。

## 5. HTTP、实时通信与安全

- 查询用 GET，创建或执行用 POST，更新用 PUT/PATCH，删除用 DELETE。登录、刷新、上传、表单详情、选项、历史和操作结果走 HTTP，不等 SSE 回执。SSE 只推实时变化，串口、终端和固件分块用专用 WebSocket，不建统一业务 WebSocket。
- 管理路由按认证 → `PermissionMiddleware<"权限码">` → 类型化模型校验 → 业务执行。创建与更新约束不同则分模型；跨字段、资源归属、租户、数据范围、共享授权与状态由 Service 校验。不得放宽组合权限；第三方、固件和专用令牌保留各自授权契约。
- Service 返回 `ruvia::task<Model>` 或 `ruvia::task<void>`；普通 Controller 返回 `ruvia::task<ruvia::http_response>`，在模型存活时用 `c.json(model)` 明确响应。每层中间件最多调用一次 `next`，拒绝即终止；SSE 提交或 WS 升级后只按流契约收尾。
- 路径和 URL 拒绝无根、点段逃逸、NUL 和二次编码。仅明确受信代理下从右向左取首个不可信来源。跨源重定向禁转发令牌或 Cookie。凭据常量时间比对，外部文本严格验证 UTF-8。
- **每页最多一条活跃 SSE**，组件、弹窗和抽屉共享；无实时需求不建连，公共布局不订阅。视图关闭即退订，切换范围先退旧再订新。SSE/WS 建连鉴权，期间复核事件查询和命令权限，及时处理撤销。
- 首订一次快照；真实变化携实体 ID，只查询和更新受影响数据及对应 Query 缓存。指标不刷配置列表；高频同批合并，连续数据保序并施加背压。无变化不重复推送，注释心跳不触发业务查询。
- **禁业务轮询**：不用 `refetchInterval`、`setInterval`、递归 `setTimeout`、定时重订阅、失效或重挂载；服务端不定时查差异造事件。进入页面、筛选、分页、手动刷新和写入成功后可按需刷新。
- 仅断开或失败后有界退避重连，立即显示状态并允许手动重试，不丢已接受操作身份。恢复时补遗漏或发一次恢复快照。退订、离页、退出登录或断线及时清理所属 Worker 资源。

## 6. 前端、客户端与固件

- `web/` 用 React 19、Ant Design、Tailwind CSS 4。TanStack Query 管服务端状态，Zustand 管客户端状态，Zod 校验，虚拟列表用 `@tanstack/react-virtual`，拖拽用 `@dnd-kit`。会话状态只读写，认证刷新由所属 Service 在应用入口注入请求层。
- `web/pages/<模块>/` 入口 `index.tsx`，私有目录仅 `components/`、`schemas/`。按需用 `<名称>.types.ts`、`.schema.ts`、`.api.ts`、`.service.ts`；HTTP 与 SSE 归 API，业务操作和查询缓存归 Service。页面只用本模块 service/types/schema、其他模块公开 service/types 和公共 UI、状态接口。`web/generated/` 禁手改。
- selector、Hook 默认值和 effect 依赖保持引用稳定，路由有错误兜底。主题走 `web/config/theme.ts` 或 Tailwind，`web/styles/index.css` 仅框架导入、层声明和主题变量，不覆盖组件样式。
- 表单统一 `FormModal`，仅打开边沿或命令式打开入口先 `resetFields()` 再初始化一次。禁异步列表、SSE、易变 props 或 `afterOpenChange(true)` 重填编辑中表单。关闭只在 `afterClose` 清理，提交绑定 `confirmLoading`。写入成功等待关联 `invalidateQueries` 完成，受控操作保留待确认状态，失败回滚。
- 弹窗默认宽 `720px`、最大高 `min(720px, 90dvh)`，标题和操作区固定，长内容独立滚动，调用方 `styles` 优先。宽编辑器单列，抽屉内弹窗显式提高 `zIndex`。标签纵排，必填标在 `Form.Item`；多列用 `grid-cols-1 gap-x-4 sm:grid-cols-2`，单位用 `suffix`，说明用 `extra`/`tooltip`，长多选用 `maxTagCount="responsive"`。禁废弃属性。
- 左树或筛选、右平面表格。`PageContainer` 主体弹性纵排，滚动区用 `min-h-0 flex-1`，表头与 `footer` 分页固定，表高用 `useTableScrollY`，禁硬编码视口减法和嵌套滚动。虚拟列表切换数据后重测并恢复位置，指标卡用 Grid。
- [Windows 客户端](clients/windows/README.md)：WinUI 经控制器和 IPC 调用，不引服务、运行、存储或传输实现，`modbus_server` 同样适用。Service 管会话、重试、撤销与恢复，状态存储管持久化与加密，WireGuard 适配管隧道与密钥。平台通信遵守 HTTP/SSE 禁轮询。构建、测试和安装统一用 CMake，禁 `.ps1` 构建脚本。
- [VPN](docs/vpn.md) 断开、注销、删除或撤销后回收地址，优先复用空闲地址。复用前从 Hub 移除旧 Peer，释放失败保留重试身份，迟到请求不得影响新连接。
- 保持第三方与已部署 EdgeNode 兼容，保留 `0.3.70` 协议、API、配置、任务与升级路径。移除兼容须迁移测试通过、有兼容窗口且用户明确批准。固件升级用有界 WebSocket 分块并支持断点续传。

## 7. 验证与交付

- 通过公开接口在最低可观察层断言结果。缺陷先复现再回归，覆盖失败路径和资源回收；并行隔离数据、频道与监听端点。只补契约缺口，不测私有实现、接线、mock 回声、偶然默认值、仅不抛或跨层重复断言。
- 仅架构守卫可检查源码边界（`tests/architecture-test.cpp`、`tests/client-architecture-test.ts`）；`static_assert` 只约束明确承诺的契约。协议与纯逻辑用单测，生命周期测启停、取消与回收，存储、消息及进程交互用真实后端，客户端和安装包做原生自检。

| 改动 | 验收 |
|---|---|
| 纯文档 | `git diff --check`，核对链接、路径与命令。 |
| 服务端 | LF、clang-format 21 `--dry-run --Werror`、Release 零警告构建、`ctest --test-dir build --output-on-failure` 单测与相关集成。内存或并发缺陷记录触发条件与后果，按风险选 ASan/UBSan 或 TSan。 |
| 前端与契约 | `bun run typecheck`、`bun run lint`、`bun run format:check`、`bun test`（`tests/*-test.ts(x)`）、`bun run build`，修改文件过 Biome。 |
| 页面与实时 | 真实浏览器验证窄屏、滚动和编辑不回弹；以网络和服务端记录核对单 SSE、空闲无业务查询、精准更新、断线不轮询和恢复完整。 |
| 权限 | 逐路由验证未登录、无权限、合法权限、权限撤销和数据越权。 |
| Windows 与 CI | 原生服务、WinUI 和 `modbus_server` 构建自检、安装升级留存；核对工作流、缓存键和制品路径。 |

- 本地构建、临时脚本、日志和测试数据只放根 `build/`，不用 `/tmp`；CI 用 `build/ci/`。按 [工作流](.github/workflows/build.yml) 和 [构建指南](docs/build.md) 选工具链。Linux Clang/musl 与 Windows x64 MSVC `/utf-8` 静态 CRT 保持零警告，不大范围压制告警。
- Bun 用 `bun install --frozen-lockfile`。C++ 依赖由根 `vcpkg.json` 固定基线，覆盖放 `ports/vcpkg/`；未收录依赖用 CMake `FetchContent` 固定提交或归档 SHA256。Ruvia 固定正式版和归档 SHA256，升级统一迁移公开 API，禁 `detail` 或兼容包装；能力不足先说明缺口。
- `README.md` 只写当前可验证的系统定位、组件、前置条件、最短启动命令、`.env.example` 引导和专项文档导航。区分 POSIX 与 PowerShell/MSVC，命令以清单和 CI 为准；仅影响准备、启动、部署或顶层入口时更新。不写规划、变更流水、内部地址或凭据。
- 如实区分通过、失败和未覆盖。性能结论注明输入、构建配置与基线；微基准不代替端到端数据。交付核对实体、分层、依赖环、无用文件和生成产物。发布须双平台服务端构建测试及 Windows 客户端构建通过，可执行文件和同级 `web/` 来自同一提交。
- Git 用仓库账户和简短英文提交，每轮验证后只提交并推送本任务改动。禁强推或擅动 Tag/Release；未核对远端流水线注明“CI 未核对”。凭据不入库、日志、文档或制品。
