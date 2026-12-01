# IotEngine Modbus Server

独立的 Windows 10/11 x64 Modbus TCP 多端口多从站网关。WinUI 3 界面通过本机命名管道异步配置 Windows 服务。关闭界面后，已启动的网关继续运行。系统重启后，服务按上次保存的启用状态恢复运行，并尝试续期平台会话。

## 使用

1. 使用管理员权限安装 MSI，从开始菜单打开 **IotEngine Modbus Server**。安装用户可操作本机服务。
2. 在登录页登录固定平台 `https://i.a-z.xin/`。登录后进入工作区并加载当前账号有权访问的设备，选择设备后会加载该设备的可见点位。平台需部署专用 Modbus Server API。映射可写点位时，账号还需要操作权限，且设备必须启用远程控制。
3. 左侧「Modbus 从站」列表可点击「新建」「编辑从站」「删除从站」管理多个从站，在弹窗中配置**从站名称、监听 IP、端口与站号（1~247）**：
   - 默认监听 `127.0.0.1:502`（站号 `1`），也可填写 `0.0.0.0` 或本机指定网卡 IPv4 与自定义端口。
   - 支持同时监听多个端口；同一监听 IP 和端口下可配置多个不同站号的从站。
4. 右侧为当前从站的 Modbus 寄存器映射表。点击「添加映射」或双击条目在弹窗中选择平台设备、点位（自动按源数据类型匹配寄存器区与类型）及写入操作。四个寄存器区各自从零基地址 `0` 按顺序自动连续排址，支持直接拖动条目或点击上移/下移调整顺序并自动重排地址。完成后点击「保存配置」，再点击「启动网关」。修改配置前，先停止网关。
5. 点击「刷新状态」查看平台连接和最近的写入结果。卸载前可通过「退出登录」清除保存的会话。

四个寄存器区地址相互独立。线圈和离散输入使用 `BOOL`，保持和输入寄存器使用 16/32/64 位整数或 IEEE 754 浮点。多字值高字在前，每个字以网络字节序传输。读支持 01/02/03/04，写支持 05/06/0F/10。写入只允许显式标记为可写的线圈和保持寄存器。一帧写入必须覆盖每个值的全部字，并属于同一设备及同一 MQTT 控制消息（如果适用）。

读取使用 SSE 推送的有效样本。点位无值、设备离线或设备访问被撤销时返回异常 0B，平台断线或查询权限被撤销时返回 0A，读到未映射地址时返回 02。写入以全部平台命令的 `SUCCEEDED` 回执为准。执行失败返回 04，等待超时返回 0B，并发写入返回 06。超时后命令仍可能在设备上完成，应核对设备状态再决定是否重试。写入不会用目标值覆盖采样缓存。配置保存在受保护的 Windows 注册表项内，续期令牌使用服务账户的 DPAPI 加密。

## 平台接口

登录和续期使用平台账号接口。网关业务接口统一使用 `/v1/modbus-server`。

| 路径 | 用途 |
| --- | --- |
| `GET /devices` | 枚举账号有权访问的启用设备 |
| `GET /devices/:id/points` | 枚举可见点位及可选写入操作 |
| `GET /events?deviceIds=…` | 订阅映射设备的实时值和访问范围，最多 128 台 |
| `POST /devices/:id/commands` | 提交设备命令 |
| `GET /commands/events?commandIds=…` | 订阅已接受命令的执行回执 |

目录和实时数据要求 `iot:device:query` 与设备查看权限。写入及读取回执还要求 `iot:device:command` 与设备操作权限。权限事件到达后，已连接的 Modbus TCP 客户端也无法再读取被撤销设备的缓存或提交新写入。

## 构建

使用 Visual Studio 2026 C++ 工具链、Windows SDK 和仓库固定的 Bun、WiX。构建命令与仓库现有 MSI 一样使用 WiX 7 的 `-acceptEula wix7`。

```powershell
mise install
mise exec -- cmake -S clients/windows/modbus_server -B build/windows-modbus-server -G "Visual Studio 18 2026" -A x64
mise exec -- cmake --build build/windows-modbus-server --config Release --target windows-modbus-installer --parallel 4
```

安装包位于 `build/windows-modbus-server/Release/IotEngine-Modbus-Setup-0.1.2-x64.msi`。
