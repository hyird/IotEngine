# IotEngine

工业物联网管控平台，提供多协议设备采集、EdgeNode 边缘接入、GB28181 视频、数据同步、告警、开放接入与 WireGuard VPN Hub 能力。

## 核心组成

- `service/`：C++20 + Ruvia 服务端（内嵌 ZLMediaKit `mk_api` 媒体面）。管理接口统一使用 `/v1/*` 复数资源路由。直连设备、Edge 和 HTTP 共用一组 Worker；采集在接入 Worker 内计算并批量写入 PostgreSQL，HTTP、SSE 和开放接口共用实时视图。详见[遥测写入与恢复](docs/build.md)。
- `web/`：React 19 + Ant Design + Tailwind CSS 4 管理端，构建产物输出至 `build/web/` 并由后端静态托管。
- `clients/windows/`：Windows 原生 WireGuard VPN 服务与 WinUI 客户端，以及独立的 Windows Modbus TCP Server 网关。
- EdgeNode 与开放接入兼容：保留 `GET /edge/v1/connect` WebSocket 接入与 Nanopb/Protobuf 线协议（兼容 `0.3.70` 及 `0.3.86`–`0.3.89` 边缘固件的配置下发、原始采样与分块固件升级），并完整保留外部 Webhook（`X-IOT-Event`、`X-IOT-Timestamp`、`X-IOT-Delivery`、`X-IOT-Signature: sha256=<hex>` 及 6 种事件信封）与 `/open-api/device/{list,realtime,history,command,alert}` 外部接口契约。

## 环境与前置条件

- **C++20 工具链**：Linux 使用 LLVM/Clang musl 工具链（`x64-linux-musl`），Windows 使用 Visual Studio 2026 MSVC（`x64-windows-static`）；Windows 原生客户端使用 Visual Studio 2022 C++ 工具链与 Windows SDK（见 [clients/windows/README.md](clients/windows/README.md)）。
- **构建与前端工具**：CMake `>= 3.28`（运行 CTest 集成测试夹具需 `>= 3.29`）、Ninja（Linux）、Git、已 bootstrap 的 vcpkg（环境变量 `VCPKG_ROOT` 指向其根目录）、`mise` 与 Bun `1.4.4`。
- **运行依赖**：PostgreSQL / TimescaleDB、Redis 6.2 或更高版本。

## 快速开始

所有构建产物统一放在仓库根 `build/` 目录。

### 1. 准备配置与前端依赖

Linux（POSIX shell）：

```sh
cp .env.example .env
mise install
mise exec -- bun install --frozen-lockfile
```

Windows（PowerShell）：

```powershell
Copy-Item .env.example .env
mise install
mise exec -- bun install --frozen-lockfile
```

启动前在 `.env` 中修改实际的数据库连接、Redis 连接、不少于 32 个字符的随机 `JWT_SECRET`、`JWT_REFRESH_SECRET` 与 `IOT_SECRET_KEY`（用于开放接入及第三方凭据静态 AEAD 加密），并在首次创建管理员前设置密码 `IOT_INITIAL_ADMIN_PASSWORD`（至少 12 个字符）。已有用户的数据库不需要此项；空库缺少此项时拒绝启动，不在日志中生成或输出密码。

### 2. 构建与启动服务端

Linux（POSIX shell）：

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --config Release --parallel
./build/iot-engine
```

Windows（PowerShell / Visual Studio 2026）：

```powershell
cmake -S . -B build -G "Visual Studio 18 2026" -A x64
cmake --build build --config Release --parallel
cmake -E copy_directory build/web build/Release/web
.\build\Release\iot-engine.exe
```

说明：

- 根 [CMakeLists.txt](CMakeLists.txt) 默认从 `VCPKG_ROOT` 加载依赖清单（Linux 默认 `x64-linux-musl` 与 `ports/cmake/llvm.cmake`，Windows 默认 `x64-windows-static`），同时构建前端至 `build/web/`。
- 后端默认从当前工作目录加载 `.env`，从可执行文件同级 `web/` 目录托管前端资源，监听 `0.0.0.0:1102`。部署方保证每个 PostgreSQL 数据库只运行一个服务进程，用 Worker 扩展并发。运行中通过管理 API 修改配置，直接改库不会触发实时更新。首次安装使用空库和独立 Redis 逻辑库；同基线升级需先[排空旧队列并备份](docs/build.md#单进程升级)，停旧进程再运行 `--migrate-only`。不同基线请准备独立数据库。
- 普通采集在 PostgreSQL 提交成功后确认，不额外等待 WAL 刷盘；异常断电可能丢失最近几百毫秒的采集数据，时间不是硬上限。命令、权限和可靠投递保留正常事务保障。
- 前端开发联调可运行 `bun run dev`（默认监听 `5173` 端口并代理至 `PORT` 指定的后端端口）。

## 关键配置（.env.example）

完整环境变量列表与说明见 [.env.example](.env.example)：

| 分组 | 核心变量 | 说明 |
| :--- | :--- | :--- |
| 监听与 Worker | `HOST`、`PORT`、`WORKERS`、`HTTP_ACCESS_LOG` | 默认 `0.0.0.0:1102`；省略 `WORKERS` 时按可用 CPU 分配，显式配置范围 `1–64` |
| 数据库与存储策略 | `DB_HOST`、`DB_PORT`、`DB_USERNAME`、`DB_PASSWORD`、`DB_DATABASE`、`DB_POOL_SIZE_PER_WORKER`、`DEVICE_DATA_*` | 每个 Worker 的 PostgreSQL 连接数（默认 2，可设 2–4）与 `telemetry_frame` 超表的分块及压缩窗口 |
| Redis 与 Outbox | `REDIS_HOST`、`REDIS_PORT`、`REDIS_PASSWORD`、`OUTBOX_*` | Redis 连接、Transactional Outbox 告警阈值与事件保留天数 |
| 认证、加密与初始化 | `JWT_SECRET`、`JWT_REFRESH_SECRET`、`JWT_EXPIRES_IN`、`JWT_REFRESH_EXPIRES_IN`、`IOT_SECRET_KEY`、`IOT_INITIAL_ADMIN_PASSWORD` | 生产环境必须替换不少于 32 字符随机密钥（JWT 默认有效期 `1h` / `30d`，`IOT_SECRET_KEY` 用于静态凭据 AEAD 加密）；`IOT_INITIAL_ADMIN_PASSWORD` 至少 12 个字符 |
| 边缘与报文日志 | `EDGE_PLATFORM_ID`、`PACKET_LOG_DIRECTORY`、`PACKET_LOG_LEVEL` | 平台唯一 UUID 与异步报文日志级别（默认 `INFO`，`DEBUG` 逐帧记录收发报文，写盘量大） |
| WireGuard VPN Hub | `VPN_HUB_ENABLED`、`VPN_HUB_INTERFACE`、`VPN_HUB_LISTEN_PORT` | Hub 内核接口配置开关（默认 `true`）、网卡名与兼容回退配置 |
| GB28181 与媒体 | `GB28181_*`、`ZLM_*` | 默认关闭（`GB28181_ENABLED=false`），启用后在同进程启动 `mk_api` 与 SIP 接入 |

## 文档导航

- 构建工具链、集成测试夹具与 Ruvia 集成细节：[docs/build.md](docs/build.md)
- 原生点位、派生值表达式与设备模型投影：[docs/native_points.md](docs/native_points.md)
- MQTT 设备采集接入与控制回执：[docs/mqtt.md](docs/mqtt.md)
- 开放接入 MQTT / Webhook 事件推送：[docs/open-access-mqtt.md](docs/open-access-mqtt.md)
- 设备点位数据同步规则：[docs/data_sync.md](docs/data_sync.md)
- WireGuard VPN Hub 内核隔离与调度：[docs/vpn.md](docs/vpn.md)
- EdgeNode 外部 IO、Modbus TCP 网关、原始采集与流量边界：[docs/edge_external_io.md](docs/edge_external_io.md)、[docs/edge_modbus_gateway.md](docs/edge_modbus_gateway.md)、[docs/edge_raw_acquisition.md](docs/edge_raw_acquisition.md)、[docs/edge_command_deadline.md](docs/edge_command_deadline.md)、[docs/edge_traffic.md](docs/edge_traffic.md)
- [D700Tm 的 LuatOS EdgeNode](clients/luatos/d700tm/README.md) 包含 Y100E 旧板核对、三路 RS485 配置与 LuaTools 打包说明。
- Windows 客户端与 Modbus Server 网关：[clients/windows/README.md](clients/windows/README.md)、[clients/windows/modbus_server/README.md](clients/windows/modbus_server/README.md)
- 前端视觉系统与仓库工程规范：[DESIGN.md](DESIGN.md)、[AGENTS.md](AGENTS.md)
