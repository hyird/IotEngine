# D700Tm 的 LuatOS EdgeNode

本目录是设备端 Lua 脚本。使用 IotEngine 的 [Edge Protobuf 协议](../../../service/features/edge/edge.proto)和 `/edge/v1/connect`，不需要单独的 MQTT 转换服务。

## 先核对硬件

**旧版 D700Tm 选择 `Y100E`。在确认板号、适配底包及原厂恢复办法之前不要下载固件。** ZIP 只包含脚本，不含 CORE、原厂 DTU 固件或升级镜像。脚本下载也会替换原有应用。

- 银尔达的 [DG100W](https://www.yinerda.com/productinfo/3913688.html) 明确使用 Y100E，但该产品只有一路 RS485。[银尔达二开引脚表第 63 节](https://yinerda.yuque.com/yt1fh6/bihsy5/wlbazx2as7o46v0g#u0e3272fb) 的 D700Tm 对应 Air780EPM。不能由模组名推算旧版三路端子接线或选择 `.soc`。
- 保留出厂配置。先用 LuaTools 查看原机正常上电日志中的芯片、BSP 和固件版本，再核对模组丝印与 PCB 版本。对外提供日志时遮挡 IMEI、ICCID 和凭据。按[银尔达二开说明](https://yinerda.yuque.com/yt1fh6/4gdtu/wus8ddn3y3kv1sty)向销售索取对应板号的硬件资源表、LuatOS 底包及恢复固件。重点核实 UART 编号、方向脚与电平、是否自动换向、供电控制、SIM 选择、看门狗型号和引脚。
- [board.lua](board.lua) 的 `Y100E.uarts` 默认留空，不切 GPIO 电压或 SIM，不驱动指示灯、看门狗或串口。若有独立看门狗，未适配时可能周期复位。接入平台后只声明已配置的能力，零端口时不接收采集配置，仍可进行审批、心跳、状态和日志联调。
- 确认接线后按 A1/B1、A2/B2、A3/B3 顺序填写最多三项，每项使用 `{uart = 串口号, en = 方向GPIO, rx = 接收电平}`。硬件自动换向时省略 `en` 和 `rx`。平台路径依次为 `/dev/ttyS1` 到 `/dev/ttyS3`，顺序对应端子。禁止以调试口补足三路。若有外扩串口芯片，须先适配驱动。
- 仅在确认是新版硬件时使用 `Air780EPM`。该配置使用 UART1 和 GPIO25（按低电平接收配置，需实测）、UART2/3 自动换向、GPIO27 指示灯、GPIO28 [Air153C 看门狗](https://docs.openluat.com/osapi/ext/exair153x_wdt/)，启用 3.3 V GPIO 和自动选卡。

## 生成脚本

在仓库根目录执行。先按[构建指南](../../../docs/build.md)配置服务端依赖，以取得同版本的 `protoc` 和 `nanopb.proto`。默认读取 `build/windows-server-release`，其他构建目录用 `--build` 指定。没有本地 vcpkg 工具时使用 PATH 中的 `protoc`。

```powershell
uv venv --python 3.13 build/d700tm/venv
uv pip install --python build/d700tm/venv/Scripts/python.exe protobuf==7.37.1 lupa==2.9 websockets==17.4
$python = "build/d700tm/venv/Scripts/python.exe"
& $python clients/luatos/d700tm/build.py --module Y100E
& $python tests/integration/edge/d700tm_test.py -v
```

不传地址时仅在已配置的串口上按 9600 8N1 被动统计接收字节，零端口时只打印启动信息。部署时将示例域名替换为实际平台域名，把用于验证该站点的根证书 PEM 放在本地构建目录，再次打包。

```powershell
& $python clients/luatos/d700tm/build.py --module Y100E --url wss://example.org/edge/v1/connect --ca build/d700tm/platform_ca.pem
```

- `build/d700tm/LuaTools/` 包含入口 `main.lua`、功能模块、生成的 `edge_fields.lua` 和 `settings.lua`。同一构建目录仅保留最后一次设置。归档为 `build/d700tm/D700Tm-Y100E-LuaTools.zip`。部署参数、证书和生成文件不进仓库。仅隔离实验环境允许显式 `--allow-ws` 配合 `ws://`。
- 底包需支持 Lua 5.3 位运算、`string.pack/unpack`、`mcu.ticks2`、`sys`、`mobile`、`crypto`、支持 CA 校验的 `socket` 及可读写和改名的文件系统。有接线的配置还需 `uart` 和相应板级库。核对底包和恢复条件后，在 LuaTools 中加载解压后的全部 Lua 文件，入口用 `main.lua`。检查启动日志的板型、BSP、版本、整数位宽与已启用串口数。
- 联网后先在平台核对真实 IMEI 并审批，检查心跳、信号、日志和设备能力。再用独立的测试从站逐路验收收发、方向切换和口序，确认无误后再接现场总线。仅对测试从站验证写入和回读。平台 URL、IMEI、板型参与本地存储隔离，切换前应确认已完成补报。
- 测试运行生成后的脚本，源码变更需先重新打包。测试通过 Python Protobuf 对照线协议、使用本地 TCP 测试 WebSocket，模拟 UART 和移动网络。将环境变量 `LUA32` 指向以 `LUA_32BITS` 构建的 Lua 5.3 可执行文件可额外验证 32 位版的时钟、会话号和配置版本。仍需实机验证底包接口、TLS、内存、Flash、看门狗和三路并发。

## 功能与限制

| 能力 | 实现范围 |
| --- | --- |
| 平台接入 | 单平台 WebSocket 二进制协议 v6、IMEI 注册和审批、重连、Ping/Pong、心跳、移动网络状态、日志查询和级别设置 |
| 配置和采集 | 按项和整批核对 SHA-256，校验通过后切换并保存，重启恢复。终端上报[原始请求和应答](../../../docs/edge_raw_acquisition.md)，平台按快照解析并计算派生点 |
| Modbus RTU | 三口独立调度，01/02/03/04 合并读取，05/06/15/16 连续写入并回读。寄存器写入要求比例为 1，32 位 Lua 限线圈、16 位整数和 FLOAT32 |
| DL/T 645 | 1997/2007 读表、唤醒、续读，单点 BCD、有符号 BCD、HEX 写入及回读。电表写请求不进入串口调试镜像 |
| SL 651 | 二进制主动上报接收、校验、顺序多帧、短期去重和基本确认。未覆盖主动查询、图像及完整补发流程 |
| 控制与恢复 | 校验[平台命令期限](../../../docs/edge_command_deadline.md)，写前保存不确定状态，写后回读。断电后只补报结果。保留 16 个命令槽位，未确认结果不被覆盖 |
| 串口运维 | 监听与手动调试，断连或 60 秒无操作恢复。支持串口到 TCP 客户端的 DTU 透传、注册包、心跳、状态和跟踪 |

串口采集与 DTU 不能同时占用同一端子。上限为 48 台设备、512 个配置项、48 KiB 配置项数据和 16 KiB 单条消息。单次采集最多 128 对报文，含开销预算 12000 字节，不做跨消息分片。采样先落盘，收到匹配的 ACK 才删除。离线队列最多 64 条且合计不超过 128 KiB，队满拒收新记录并记错。内存日志保留 48 条。这些上限未在旧板测定，需结合可用内存和 Flash 擦写寿命确定采样与上报周期。

暂不支持多平台、网络 PLC 协议、Modbus TCP 网关、外部 IO、远程终端、VPN、LAN 桥接、远程网络参数修改和固件升级。不要下发 OpenWrt 镜像。
