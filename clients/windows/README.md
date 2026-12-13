# IotEngine Windows 客户端

独立网关的安装和配置见 [Windows Modbus Server](modbus_server/README.md)。

Windows 10/11 x64，C++20 / C++/WinRT + WinUI 3 原生 Fluent 控件，WiX 7.0.1 Burn EXE 内嵌 MSI。Windows App SDK 随包部署，用户无需另装运行时。

界面支持 Per-Monitor V2、高分屏缩放、紧凑窗口布局、系统主题。平台地址不显示在界面。勾选“记住账号密码”后，成功登录的凭据存入当前用户 Windows 凭据管理器；取消勾选会清除保存项。

仅注册一个后台服务 IotEngine.tunnel，显示名称 IotEngine。该 C++ 服务直接调用官方 WireGuardNT 驱动 API 管理网卡、地址、路由和隧道，同时订阅平台配置、刷新令牌并恢复连接。GUI 仅用于配置和查看状态，关闭 GUI 不影响隧道或配置同步。服务运行于 LocalSystem，程序安装到 Program Files/IotEngine（安装或修复时自动停止并移除旧版 `iot-egine.tunnel` 服务）。不包含独立隧道宿主或第二个隧道服务。内部状态保存在 ProgramData/IotEngineVpn，凭据键沿用已有标识以保留用户数据。

从桌面或开始菜单启动，登录后选择设备并应用。VPN 开关独立控制连接：关闭时仍可保存设备选择，再次开启使用当前选择；关闭窗口不停止已开启的后台连接。平台 Web 开启的是节点 VPN 能力并预分配地址和虚拟网段，客户端开启 VPN 且选中节点才产生隧道需求。最后一个客户端停止使用后，节点隧道停止，节点地址与虚拟映射保留；Windows 客户端自身的 Peer 地址按原规则回收。

IPC 状态新增 `vpnEnabled` 表示用户开启意图，`tunnelRunning` 表示实际运行状态。`apply` 请求传 `vpnEnabled=false` 时只保存选择并断开，不注册 Peer 或创建隧道；省略该字段保留原有启用行为。GUI 始终显式传入开关状态。

本机服务未安装、未启动或管道不可用时，界面显示「修复服务」；确认管理员权限后重新注册并启动 `IotEngine.tunnel`，不必关闭窗口或重跑安装包。登录、设备查询与写操作使用 WinHTTP HTTP/JSON，配置变化通过 SSE 推送，不轮询业务数据。取消订阅不影响其他请求；注销或停止服务时取消会话内仍在进行的请求与订阅。

## 目录结构

`clients/windows/CMakeLists.txt` 是客户端统一构建入口，按职责组织源码：

```text
windows/
├── winui/           # WinUI 界面、连接控制器、用户登录凭据与 NuGet 锁定
├── service/         # 后台连接服务、平台 HTTP/SSE、状态存储与 WireGuard 适配
├── service_control/ # 安装期间的服务控制、快照与恢复
├── common/          # 共享产品与 IPC 契约、文本、文件、JSON 与加密基础操作
├── assets/          # 产品图标与版本资源
├── vendor/          # 实际使用的第三方头文件及许可证
├── tests/           # 原生单元测试与传输探针
├── cmake/           # 依赖准备、构建、打包与安装验证
└── installer/       # WiX 安装定义
```

WireGuard 密钥由 Windows CNG Curve25519 生成，构建仅获取 WireGuardNT SDK，无需 Go 或 MinGW。

界面通过 IPC 调用后台服务；`common/` 不依赖界面或服务实现。构建产物统一放在仓库根 `build/`。

## 构建

WiX 7 构建命令显式接受 `wix7` EULA；构建前需确认 [OSMF 条款](https://docs.firegiant.com/wix/osmf/) 的适用条件。
在 Windows x64、Visual Studio 2022 C++ 工具链及 Windows SDK 环境下，先通过根 `mise.toml` 准备 Bun、.NET SDK 和 WiX，再配置 CMake：

```powershell
mise install
mise exec -- cmake -S clients/windows -B build/windows-client-cmake -G "Visual Studio 17 2022" -A x64
mise exec -- cmake --build build/windows-client-cmake --config Release --target windows-client --parallel 4
mise exec -- cmake --build build/windows-client-cmake --config Release --target windows-installer --parallel 4
```

`windows-client` 会构建 WinUI、后台服务、WireGuardNT 驱动 DLL，运行 native CTest、生成自包含包并执行打包 GUI 自测；`windows-installer` 在此基础上生成 `build/IotEngine-Setup-0.7.4-x64.exe`。已验证的包可以直接运行 `cmake --build build/windows-client-cmake --config Release --target windows-installer-from-package` 重新生成 WiX 安装包。

WinUI NuGet 依赖版本和 SHA256 固定在 winui/packages.lock.json；WireGuardNT SDK 固定在 wireguard.lock.json。安装时要求管理员权限，日常 GUI 不需要提升权限。安装会绑定发起安装的用户 SID，可通过 MSI OWNER 属性指定用户。

## CI 与源站下载

`.github/workflows/build.yml` 的 `Windows client installer` 任务通过 CMake 构建 `windows-installer`，执行原生测试和打包自测后上传独立客户端制品。依赖下载与校验仍由 CMake 入口完成。

`build/windows-client-downloads/` 包含固定下载名 `IotEngine-Setup-x64.exe`、SHA256 校验文件和 `windows-client.json`（版本、源码提交、大小和哈希）。Linux 和 Windows 部署制品都将同一提交的客户端放入 `web/downloads/`，边缘节点页通过源站 `/downloads/IotEngine-Setup-x64.exe` 下载。

部署时必须保留完整 `web/downloads/`；仅更新前端时也需带上已发布的客户端文件。在源站 HTTPS 的 Nginx `server` 块中引入 `ports/nginx/windows-client-downloads.conf`，由 Nginx 直接提供下载、支持范围请求并让缺失文件返回 404。避免缺失安装包时落入前端 SPA 回退；部署后核对下载内容与 SHA256。前端页面仍由后端 `document_root` 托管（后台自动每秒刷新静态索引快照）。

WiX 安装事务保存服务配置，失败时恢复；同版本重构包通过 MSI 升级事务替换旧包，避免旧 Bundle 的后续卸载删掉新服务。不包含旧 Inno 或旧服务名的迁移路径，这类旧安装须先卸载。CI 通过 `windows-installer-lifecycle-test` 实际验证首次安装、同版本覆盖升级、修复后服务存在且自动运行，以及卸载后服务移除；此目标仅允许在隔离 Windows CI 环境运行。代码自测不等同于多显示器实机验收。

同一账号可在多台电脑同时使用：每台电脑生成独立密钥，服务端按客户端公钥创建 Peer 和分配独立 IP；同一公钥重试保留原 IP，退出一台不撤销另一台。同步时间按本机时区显示 yyyy-MM-dd HH:mm:ss。

安装包省略未使用的 Windows ML 引擎 DirectML.dll、onnxruntime.dll、onnxruntime_providers_shared.dll；保留 WinUI 离线运行时。后续若增加 AI/机器学习功能，须重新纳入这些依赖。

WiX 引导程序和 MSI 均禁用创建系统还原点；保留安装事务回滚。默认安装无需选择组件或目录。

服务启动时先向平台验证保存的登录状态，再显示已登录。VPN 关闭时也会验证一次，不会为此创建隧道。登录失效时需重新登录；平台暂时不可用时保留配置，可手动重试。连接中或已连接时，手动同步、重复连接或再次应用同一批设备仍向平台确认配置，但保留当前订阅，不会让现场节点先断开再连接。订阅失效后须等新订阅收到配置并重新确认节点可达。

本机网卡启动后先显示「连接中」。收到平台配置订阅首帧后，客户端通过隧道向本次配置中的节点虚拟地址发送 ICMP 回声，全部响应后立即显示「已连接」。首次回声会等待节点启动与握手，不设固定延时。断开、退出或切换配置会取消旧检查，新连接无需等旧回声超时。确认成功后不再定时探测。

节点可达不代表现场设备的每个端口都可用。45 秒内未能确认时显示「连接异常」，保留隧道和设备选择；请检查节点网络和 ICMP 设置后手动同步。

设备列表在登录或恢复账号时读取，之后通过「刷新」按钮按需获取在线状态、名称、地址和网段，不做周期性业务查询。刷新保留未应用的勾选与搜索条件；请求失败保留上一份列表并提示错误。GUI 定时读取的本机 IPC 状态只反映服务内存中的连接状态，不触发平台设备查询。

退出登录前弹出确认，默认选择取消。后台自动刷新访问令牌及刷新令牌；正常在线运行不依赖 GUI 续期，长期停用超过刷新令牌有效期后需重新登录。

## 运行日志

后台服务将 UTC 时间、进程 ID、连接状态变化和异常写入 `%ProgramData%\IotEngineVpn\vpn-service.log`（UTF-8）。单文件达到 5 MiB 后轮转为 `vpn-service.log.1`，保留一份历史。日志不记录请求正文、VPN 配置、密码或密钥。服务启动失败且日志尚未生成时，检查 Windows 系统事件日志中的 `Service Control Manager`。

管理员 PowerShell 实时查看：

```powershell
Get-Content "$env:ProgramData\IotEngineVpn\vpn-service.log" -Tail 100 -Wait -Encoding utf8
```
