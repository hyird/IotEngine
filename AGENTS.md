# AGENTS.md

- 默认中文，路径、命令和标识符保留原文。能推导就执行，只在实质性歧义时提问。
- 改前看 `git status`，保留他人改动；先读接口、真实调用方和相关测试。
- **正确 > 简单 > 快。** 先删代码、合并重复，再考虑新增；性能结论要有实测。
- 不为旧实现保留兼容层：改接口就一次改完调用方、测试和文档。本文件只写长期约束，过时即改。

## 分层

- `service/server.cpp` 是唯一入口。`service/assembly/` 创建 Worker、绑定端口、启停组件，按依赖顺序启动、逆序停止。
- `modules/`：管理 API。Controller 只管路由、参数和响应，`.service` 负责业务、授权和事务，`.query` 聚合实时查询。
- `features/`：设备接入与后台任务。`.runtime` 管启停，`.processor` 管业务，`.transport` 管网络，`.protocol` 管编解码。
- `common/` 放跨域契约（消息、端口、基础类型），`infra/` 放运行设施，`utils/` 放纯函数，三者不依赖业务。
- 依赖单向：`features/` 可用 `modules/` 的 `.entity.h` 和 `.service.h`；`modules/` 只经 `common/` 的端口使用后台能力；`features/` 不引 `middleware/`。由[架构检查](tests/unit/architecture/architecture-test.cpp)保证。
- 同一能力只留一条主链。至少两处真实复用才抽象，不写透传壳和假设性扩展点。

## Worker 与并发

- Service、Collector 两类 Worker，同类对等。可变状态只归一个 Worker：同 Worker 直接调用；同进程跨 Worker 只传不可变数据或转移所有权；跨进程经 PostgreSQL 或 Redis。
- 队列有界，满了就拒绝，或明确丢弃并计数。停机先停来源，再排空，最后释放依赖。
- 模块不建线程，阻塞或重计算放 `ruvia::blocking_pool`。锁不跨挂起点。
- 协程参数和逃逸 lambda 拥有自己的数据；异常不穿过 C SDK 边界，不静默吞掉。
- 协议解析先验界再运算，分片和积压都有上限，超时用 `steady_clock`。

## 遥测主链

- 协议会话或 Edge 会话 → `telemetry::Router` → 归属 Worker 的信箱 → 一个 PostgreSQL 事务 → 回执 → 实时视图、事件与同步。归属由设备 ID 固定决定，归属 Worker 是该设备状态的唯一写入者。
- 轮询投递后不等待，积压超限或进程崩溃时可以丢，下一轮会重读。MQTT、SL651 和 Edge 在事务提交后才向设备确认，重投按采集标识去重。
- 不变量：`telemetry_state` 快照加其后的 `telemetry_frame` 等于已提交的内存状态。历史推不出的变化（未入历史、乱序、派生窗口）须与样本同事务保存快照；提交失败就丢弃内存状态，从库恢复。
- `telemetry_layout` 以内容为标识，写入后不改；历史帧只存取值，读取时再展开。
- 遥测不经 Redis。Redis 只承担会话、租约、命令、事件投递和跨实例通知。

## 数据与接口

- 表结构直接维护在 `service/config/migrations/0001_initial/`，改表即改基线并重建数据库。出现必须保留数据的正式部署后，再改为追加迁移。
- 每张表一份 `RUVIA_DB_ENTITY`，归所属模块，跨模块复用的放 `*.tables.entity.h`。优先用 Ruvia 查询构造，参数化，表达不了才写原生 SQL。
- 事务内只等数据库。对外动作先落库（命令、Outbox），提交后执行，并且重复执行结果不变。
- 页面刷新和 Outbox 唤醒由触发器 `NOTIFY`，业务代码不另发通知。高频事务用 `infra/database/commit.h` 延后落盘，避免刷盘时占住全库通知锁；对外确认必须在落盘之后。
- 时间列用 `TIMESTAMPTZ`，API 统一 UTC。
- 管理 API：认证 → `PermissionMiddleware<"权限码">` → 模型校验 → Service 复核资源归属。外部输入在边界校验一次。凭据不进日志、文档和制品。
- 查询走 HTTP，实时变化走 SSE：每页最多一条，不做业务轮询，断线退避重连后补一次快照。

## 前端与设备

- `web/pages/<模块>/` 以 `index.tsx` 为入口。TanStack Query 管服务端数据，Zustand 管客户端状态，Zod 校验，样式遵循 [DESIGN](DESIGN.md)。生成代码只读。
- [Windows 客户端](clients/windows/README.md)和 [VPN](docs/vpn.md) 的专项约束见各自文档。
- EdgeNode 协议与固件升级是对外契约，变更须与固件配套发布；其余接口可以直接修改。

## 验证与交付

- 测试放 `tests/{unit,integration,web,fixtures}/<领域>/`，通过公开接口验证行为；缺陷先复现再修，存储和消息用真实后端。
- 按改动跑最小的相关检查，通过再提交：

|改动|检查|
|---|---|
|文档|`git diff --check`，核对链接和命令|
|服务端|clang-format 21、Release 零警告构建、相关单测和集成测试|
|前端|`bun run typecheck`、`bun run lint`、`bun run format:check`、相关 `bun test`；界面改动在浏览器里看一次|
|发布|Linux 与 Windows 构建、全部测试|

- 命令见[构建指南](docs/build.md)。本地产物只放 `build/`。依赖固定版本与哈希，Ruvia 只用公开 API。
- 用仓库账户、简短英文提交并推送本任务改动；不强推，不动 Tag 和 Release。如实说明验证了什么、没覆盖什么。
