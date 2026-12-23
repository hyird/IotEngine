# EdgeNode 命令启动截止时间

## 合同与边界

- `command_operation.deadline` 是 PostgreSQL 持久化的**执行启动截止时间**。平台将其向下取整为 Unix 毫秒，经 `CommandRequest.start_before_ms = 8` 发送；不能从节点收到命令的时刻重新计算。
- `CommandRequest.timeout_ms = 5000` 仍表示设备响应等待时间，不是启动截止时间或队列生存期。节点在首次南向写入前检查截止时间、数据库时间映射有效期及失效代次；一旦任何字节可能已发出，不因随后过期而中断或重发该写入。
- 新节点通过 `Hello.supports_command_start_before = 36` 声明能力。平台仅对声明能力的连接提供同一 PostgreSQL 数据库的 `clock_timestamp()` 样本（`HelloAck.database_time_ms = 7`，及回显 `Heartbeat.nonce = 26` 的 `HeartbeatAck.nonce = 6` / `database_time_ms = 7`）。原有 `platform_time_ms` 保留，但不得用于命令截止时间换算。
- 节点按单调时钟测量样本往返：RTT 超过 2 秒、映射年龄达到 330 秒、样本缺失、nonce 不匹配或观察到不一致的数据库时钟时，拒绝尚未启动的命令。换算只在数据库时钟于样本间稳定、相对单调时钟的速率误差不超过 1000 ppm 的前提下建立保守上界；**未观察到的数据库时钟突变、线程停顿到 `write()` 调用之间的竞态以及设备实际接收时刻，都不能由协议严格保证**。不能向用户承诺无条件的物理执行截止时间。
- 写入未发送且已过期：`REJECTED`；写入可能已发送但缺少 ACK：`UNKNOWN`，不得自动重试；写入已获 ACK 而回读失败：`UNKNOWN`，提醒核对设备状态；回读值不匹配：`READBACK_MISMATCH`。迟到且已验证的成功可将 `UNKNOWN` 更新为 `SUCCEEDED`，不确定的迟到结果不得把它改为确定失败。
- `CommandResult.actual_values` 是设备实际回读，不是目标值。平台在核验节点、设备和命令尝试归属后，仅将属于该命令提交要素的有效标量经现有遥测管线写入历史与 latest，并通过同一设备 SSE 的 `realtime` 通道更新卡片；命令状态仍通过 `commands` 通道独立更新。结果使用命令的模型身份；附加 ExternalIO 使用自己的模型存储策略与存储间隔（而非宿主主协议设置），DO 保留布尔类型，DOUBLE 使用可往返精度。失败、不确定和回读不匹配结果只要携带实际值，也必须更新实际遥测；没有实际标量或无法核验的结果不覆盖卡片。
- 回读观测时间使用 `completed_at_ms`（缺失或超前时按接收时间约束），不把迟到接收时间当成采样时间。迟到值保留历史但不得覆盖更新的 latest；同一结果信封的 `message_id` 用作遥测幂等标识。此链路不依赖刷新全列表、客户端轮询或随后一次定时采集。

## 回读回归

- `ctest --test-dir <构建目录> -R '^(edge-projector|industrial-edge-integration|telemetry-latest)$' --output-on-failure` 运行单元与隔离集成回归；CTest 自动准备集成测试的 API/PostgreSQL/Redis 环境。
- `edge-projector` 覆盖成功、失败、超时、不匹配的真实标量序列化，空标量不覆盖、ExternalIO 布尔类型和精确小数。
- `industrial-edge-integration` 模拟真实 Edge WebSocket 配置与命令结果，仅发送 `COMMAND_RESULT`（不补发采集遥测），验证同一 `/v1/devices/events` 连接收到真实回读值，并核对 `telemetry_frame` 和 Live View；包括成功、`READBACK_MISMATCH`、失败、缺失值、迟到值及重放幂等。测试内等待数据库/消费者完成仅用于断言，不是业务轮询。

## 兼容顺序与回退

1. **先升级平台，后升级节点。**`0.3.70+` 基线节点均声明 `supports_command_start_before = 36`，平台统一提供数据库时间样本与持久化的启动截止时间。
2. 升级单台新节点前确认平台已能提供数据库时间样本与持久化的截止时间，并在隔离环境验证管理端命令、nonce、断线及结果投影。节点连接旧平台或无法得到可信样本时会拒绝管理端设备写入；这不是可静默回退的写入路径。应预先安排兼容窗口并告知运维，不要让节点以本地墙钟或接收时 TTL 代替缺失的字段。
3. 节点升级任务只能经认证管理流程创建。页面超时不表示任务未创建，先查询任务状态，切勿重复提交；无明确授权不得闪机或部署。保留配置与升级前镜像，若出现回归，按已核验的管理流程安排人工恢复，不假设自动回滚。
4. 只在平台与单节点验证通过后，逐步推广。兼容窗口内保持 `0.3.70` 固件的 WebSocket 分块升级路径，不擅自删除协议字段或历史任务记录。
