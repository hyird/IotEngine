# 原生点位与派生值

所有协议共用 `derivedPoints`。原生点位负责按协议地址、类型、字节序或 JSON 路径解码；业务倍率、偏移和条件换算使用派生值表达式，例如 `x * 0.1 - 1`。原生点位配置不接受 `scale`、`offset`。协议地址偏移、BCD 小数位和已有数值精度设置保持各自语义。

MQTT 页面与 Modbus、S7、SL651、MC、FINS、DLT645、外部 IO 页面提供同一派生值编辑器。计算公式与条件表达式使用共享公式编辑器（补全、参数提示、错误标注与“展开编辑器”弹窗试算，用法见 `docs/data_sync.md` 的“公式编辑器”）。派生值采用独立 UUID，仅支持读取；下发原生点位时使用设备原始值。MQTT 枚举仍支持双向映射，不为派生值自动推导控制公式。

派生值 `dataType` 按标准标量类型设置为 `BOOL`、`INT8`、`UINT8`、`INT16`、`UINT16`、`INT32`、`UINT32`、`INT64`、`UINT64`、`FLOAT32`、`FLOAT64`。旧配置省略时按 `valueType` 默认布尔 `BOOL` 或数值 `FLOAT64`；显式类型必须与逻辑类别一致。整数支持 `rounding: round|truncate`，默认四舍五入（半值远离零），截断向零；非整数不接受该字段。先舍入再检查类型范围，越界或非有限值为 `overflow` 无效质量，不钳位、回绕或伪装有效零。`FLOAT32` 量化到 IEEE binary32，转换后的值实际用于上报、存储及下游派生输入，不只是显示格式。

表达式和窗口仍按 double 精度计算，`INT64`/`UINT64` 不承诺超过 2^53 的运算精度；转换检查采用 `[-2^63,2^63)` / `[0,2^64)`，合法结果以精确整数文本保存。EdgeNode `Hello.supports_derived_output_types = 45` 映射 `capability.derivedOutputTypes`（缺省 false）；配置追加 `DerivedPointConfig.data_type = 14`、`rounding = 15`，保留历史字段。旧节点仅允许原有 `BOOL`/`FLOAT64` 且无整数处理字段，其余类型在保存及下发时明确拒绝并要求升级至 `0.3.89` 或更新版本，不静默降级。

## 公式与函数库

派生值（计算公式与条件单位的条件表达式）和数据同步规则共用 `service/utils/expression.h` 的公式语言；前端目录 `web/utils/formula.ts` 与其逐项一致。公式最长 512 字符、最多 128 个语法节点、嵌套不超过 24 层，可以跨行书写；数值为十进制（可带指数），只引用已绑定的变量。运算符按优先级从高到低为一元 `! - +`、`* / %`、`+ -`、`< > <= >=`、`== !=`、`&&`、`||`；比较与逻辑运算得 1 或 0，`&&`、`||`、`if` 只计算需要的分支。

函数分两级：级别 1 为基础函数（任何支持派生点的边缘固件都能计算），级别 2 为扩展函数库。下表“级别”列为 2 的函数、常量 `pi` 以及 `round` 的两参数形式需要级别 2。角度均为弧度。

|函数|级别|结果与定义域|
|---|---|---|
|`if(c, a, b)`|1|`c` 非 0 取 `a`，否则取 `b`|
|`min(a, b)`、`max(a, b)`|1|较小值、较大值|
|`abs(a)`|1|绝对值|
|`sqrt(a)`|1|平方根；`a < 0` 报错|
|`round(a)`|1|四舍五入为整数，.5 远离 0|
|`round(a, n)`|2|`round(a × 10ⁿ) ÷ 10ⁿ`，.5 远离 0；`n` 须为 0–15 的整数；`a × 10ⁿ` 的绝对值不小于 2^52 时原样返回 `a`|
|`true`、`false`|1|1、0|
|`pi`|2|π（双精度）|
|`pow(a, b)`|2|`a` 的 `b` 次幂；`a = 0` 且 `b < 0`、`a < 0` 且 `b` 非整数时报错；`pow(0, 0) = 1`|
|`exp(a)`|2|e 的 `a` 次幂|
|`ln(a)`、`log10(a)`|2|自然对数、常用对数；`a ≤ 0` 报错|
|`floor(a)`、`ceil(a)`、`trunc(a)`|2|向下、向上、向 0 取整|
|`sign(a)`|2|正数 1、负数 -1、0 得 0|
|`sin(a)`、`cos(a)`、`tan(a)`|2|正弦、余弦、正切|
|`asin(a)`、`acos(a)`|2|结果分别在 [-π/2, π/2]、[0, π]；`a` 超出 [-1, 1] 报错|
|`atan(a)`、`atan2(y, x)`|2|反正切；`atan2` 为点 (x, y) 的方位角，范围 [-π, π]，`atan2(0, 0) = 0`|
|`clamp(x, lo, hi)`|2|把 `x` 限制在 [lo, hi]；`lo > hi` 报错|
|`scale(x, inLo, inHi, outLo, outHi)`|2|`outLo + (x − inLo) × (outHi − outLo) ÷ (inHi − inLo)`，超出输入范围按比例外推、不截断；`inLo = inHi` 报错|
|`between(x, lo, hi)`|2|`lo ≤ x ≤ hi` 得 1，否则 0（`lo > hi` 恒为 0）|
|`bit(x, n)`|2|`x` 第 `n` 位（0 为最低位）；`n` 须为 0–52|
|`bitand(a, b)`、`bitor(a, b)`、`bitxor(a, b)`|2|按位与、或、异或|
|`shl(a, n)`、`shr(a, n)`|2|左移、右移 `n` 位；`shl` 结果超过 2^53−1 报错，`shr` 在 `n > 52` 时为 0|
|`bcd2dec(x)`|2|BCD 转十进制（`0x1234` 即 4660 得 1234）；任一半字节大于 9 报错|
|`dec2bcd(x)`|2|十进制转 BCD（1234 得 4660）；结果超过 2^53−1 报错|

位运算与 BCD 函数的每个参数都必须是 0 到 2^53−1（9007199254740991）的整数，否则报错。函数名不跟括号时按变量处理，因此 `sin` 可以作为输入别名；常量名 `true`、`false`、`pi` 是保留名，派生点输入变量名使用它们时前端表单与后端保存（`16004`）都会拒绝。

计算报错（上表各项定义域错误、除数为 0、`sqrt` 负数）仍使派生值本次结果质量为 `invalid`；非有限计算结果及输出类型越界为 `overflow`。无效结果不猜测条件单位；数据同步规则本次不写入并把原因记为 `FAILED`；试算接口返回 `16004` 与原因。数据同步写入值的类型转换规则不变，超出目标类型范围仍拒写。

### 边缘计算的公式函数级别

Collector 链路的派生值与数据同步规则由平台计算，可使用全部函数。边缘链路设备的派生点（设备型号、外部 IO 方案与设备级派生点）随配置下发到 EdgeNode 由固件计算（原文采集与外部 IO 由平台补算的同一批派生点也同样下发），受节点固件级别限制，按节点能力放行并在不满足时拒绝（fail closed），不降级、不跳过：

- 能力上报：`CapabilityReport.derived_function_level = 13`（`uint32`）为固件实现的公式函数级别。已部署的 `0.3.70` 等固件不发送该字段（值为 0），在 `supports_derived_points = 10` 为真时视为级别 1；`supports_derived_points` 为假时级别为 0（不支持派生点）。只新增字段，已有字段编号和语义不变。平台把生效级别写入 `edge_node.capability.derivedFunctionLevel`，无需数据库迁移；平台升级前保存、尚无该键的节点记录按 `capability.derivedPoints` 推断（真为 1）。
- 保存校验：新建、修改设备（包括切换设备型号、外部 IO 方案、设备级派生点、改变边缘连接或从 Collector 链路迁到边缘链路）在同一事务提交前复核设备全部派生点，超出所在节点级别时返回 `18002`（400）；修改设备型号或外部 IO 方案时复核引用它的全部边缘设备，超出级别返回 `16004`（400），节点完全不支持派生点仍为 `16009`（409）。消息指出设备、节点、派生点、所需函数与级别，并提示升级该节点固件。
- 下发复核：配置构建再次按节点当前级别检查（固件降级、重新上报能力后同样生效）；不满足时整份配置被拒绝，原因写入节点配置状态，手动同步返回 `17012`。
- 接口：`POST /v1/protocols/validate-expression` 返回 `{requiredFunctionLevel}`，`POST /v1/protocols/test-expression` 结果增加 `requiredFunctionLevel`（含单位条件）；派生值编辑器据此及本地目录把级别 2 函数标注为“需新版边缘固件”，数据同步编辑器不标注。
- 固件实现须与上表逐项一致（含 `round(a, n)` 的计算方式、整数参数范围与报错条件），才能上报级别 2。固件源码不在本仓库，平台只验证协议字段与门控行为。部署时先升级平台，再刷写支持级别 2 的固件；固件回退到旧版本前，先把该节点设备的派生点改回基础函数。

## 配置卡片与排序

Modbus、S7、SL651、MC、FINS、DLT645、MQTT、外部 IO 沿用原有的分组小卡片布局：左侧为设备类型卡片，右侧按分组区块展示点位小卡片（名称、地址、标签、备注及编辑 / 删除），宽屏多列、窄屏单列。派生值不再单独成区，与原生点位放在同一分组中，以紫色“派生值”标签区分，分组标题显示数量与派生值个数。SL651 以功能码为原生卡片，卡片内的请求 / 应答要素继续按要素自身分组展示与排序。字典、条件单位、MQTT 属性及消息草稿同样使用小卡片；数据解析预览仍使用表格。

- 拖动卡片右上角的排序手柄调整组内顺序；拖到其他分组的卡片或分组区块可换组，拖到“未分组”区块可清除分组；拖动分组标题的手柄可调整分组顺序。也可在编辑表单中选择已有组或输入新组。
- 拖动期间，同组卡片、跨组目标中的卡片及分组区块会平滑让位，预览不写入配置；松开后保存，取消或保存失败恢复原顺序和分组。系统开启减少动态效果时不播放位移动画。
- 聚焦手柄后按空格选中、方向键移动、空格确认；Escape 取消。没有未分组的点位时不显示“未分组”区块，只在拖动卡片期间出现，作为移出分组的投放目标。
- 组内允许原生与派生值混排，拖动两种行都可以跨组。一次保存同时提交原生数组、`derivedPoints` 与可选 `pointOrder: string[]`，后者保存与分组展开显示一致的 UUID 顺序；SL651 记录功能码 UUID 和派生 UUID，不替代要素顺序。恢复顺序时先使用仍存在的 UUID，再按原顺序追加新增或未列出的行，最后聚合同组；删行不保留失效 UUID，其余顺序不丢失。MQTT 的模板编辑、编译、导入均保留此元数据。弹窗内的排序先修改草稿，确认保存后生效，取消不写入配置。
- 无编辑权限或正在保存时禁用拖动；保存失败保持原顺序和分组并显示错误。排序不改变点位标识、协议地址或其他配置字段，只有跨组拖动才更改所属分组。
- 配置内容按自然高度展开，只有右侧卡片内容区一条纵向滚动；分组和卡片不创建内部滚动区域。
- 草稿表单保留原生标签与校验；消息、字典和条件单位的草稿排序仅在确认保存后生效。条件单位按排序后的规则顺序匹配第一条成立的条件。

## 设备模型投影与执行边界

`features/configuration` 是设备参数、协议缺省值、有序原生点位、SL651 函数和派生点的唯一投影入口；Collector 运行快照、完整实时点位读模型和 Edge 配置均消费该投影。Edge 只把已有值转换为既有 Protobuf 消息，不再独立展开数据库 JSON。原始配置 JSON 保持原样，查询配置不会写回或补齐默认字段。

以下是原 Collector/Edge 差异的逐项取舍。缺省指字段缺失或 `null`；文本空串不被一概视作缺省。整数空串/无效整数使用对应字段的已有缺省值；合法整数数字 token 的 `1000.0` / `1e3` 也按整数读取，不向上取整。协议管理 API 的必填和范围限制不变，部分缺省只对历史或直接导入数据可达。

|项目|原差异|统一语义与可复核依据|
|---|---|---|
|Modbus `modbus_mode`|Collector 缺省空串，Edge `TCP`|缺失取 `TCP`；`modbus/modbus.protocol.h` 的 TCP/RTU 分支，以及 `service/config/migrations/0001_initial/bindings.h` 的边缘链路绑定触发器；Edge 根据串口或 TCP 链路写入 `RTU` 或 `TCP`。|
|Modbus `packet.mergeGap`|100 / 0|100；`web/pages/protocol/protocol.service.ts` 的默认包配置和 Collector `DeviceDefinition` 一致。`maxQuantity` 保持 125。|
|Modbus `quantity`|0 / 1|1；`modbus/modbus.protocol.h` 读组和解码原本均将 0 钳制为 1，而控制写入拒绝 0。管理 API 仍要求显式 1–4；显式历史 0 不会被冒充为缺失。|
|Modbus 字节序|两者均有继承|保留点位 `byteOrder` → 模型 `byteOrder` → `BIG_ENDIAN`，不读取已退役倍率。|
|S7 缺失 `dataType`|`UINT8` / `BOOL`|`UINT8`；`s7/s7.protocol.h` 的 BYTE/UINT8 解码读取原始首字节，避免把原始字节降为布尔；API 枚举允许 UINT8，不包含 BYTES。显式 BOOL 不变。|
|S7 缺失 `size`|0 / 1|1；`s7/s7.protocol.h` 的请求范围本就把 size 钳制至少 1；管理 API 对新点位仍要求 size。|
|S7 TSAP|`0100/0101` / 空串|`0100/0101`；`s7/s7.protocol.h` 的 `localTsap` / `remoteTsap` 在 TSAP 解码失败时也使用这两个值。显式机型 TSAP、rack/slot、连接类型不覆盖。|
|S7 握手/探测参数|仅 Collector 有字段|共享投影保留 connection → 顶层 → `5000/5000/STANDARD`；现有 `edge.proto` 无对应字段，不扩展固件协议。|
|MC 缺失字节序|`LITTLE_ENDIAN` / `BIG_ENDIAN`|`LITTLE_ENDIAN`；MC 页面新增点位和 Collector MC 寄存器解码的既有配置一致。FINS 保持 `BIG_ENDIAN`。|
|MC/FINS 缺失 `dataType`|空串 / `UINT16`|`UINT16`；两者原生寄存器解码均支持 16 位字，Edge 既有缺省如此；管理 API 仍要求显式类型。|
|DLT645 缺失类型|空串 / 无关的 `UINT16`|`BCD`；页面创建默认 BCD，`dlt645/dlt645.protocol.h` 原本只有 HEX 单独分支，其余均按 BCD 解码。显式 HEX 与其字节序不变。|
|DLT645 缺失 `length/digits`|`0/0` / `4/2`|`4/2`；页面默认值与 Edge 一致；DLT645 解码拒绝非正 length，并按 digits 插入 BCD 小数点。新配置仍须显式 length。|
|DLT645 命令 BCD 编码约束|旧 Edge SQL 把类型复制到 encoding；Collector 曾延至实际编码才拒绝超容量值|唯一模型显式保留 BCD/BCD_SIGNED encoding，准备和实际 FrameCodec 共同调用无分配的 `collector.protocol.h::command::encodeDlt645Bcd`；1 字节无符号 BCD 接受 99、拒绝 100，保留 digits=8 与 BCD_SIGNED 最高符号位语义，不套用 SL651 的 digits<=7/独占符号字节规则。HTTP 同时验证两目标的 100 拒绝；99 在 Edge 真正入队，在本测试故意离线的 Collector 中通过编码校验后返回既有路由 409，实际编码字节另由 FrameCodec 单测验证。|
|工业连接参数|相同值，解析路径重复|保持 MC `3E/0/255/1023/0/16`、FINS 全零路由、DLT645 `2007/4` 和空密码/操作员码；只由共享投影解码，显式值原样转换。|
|数值精度与可写标志|两条投影重复解析|普通协议 decimals 缺省 `-1`；SL651/DLT645 仍使用协议 `digits`，不改 S7 已有原始值解码差异。旧导入数据的 writable `true/t/1` 文本兼容保留；HTTP 仍只接受布尔。|
|SL651 函数|Collector 仅在要素上保留 code/dir，Edge 单独带 name|共享模型同时保留函数 code/name/dir（包括空函数），并给要素保留所属函数；响应要素使用 `response:` 键，只有 DOWN 普通要素可写。`sl651/sl651.protocol.h` 的响应选择和完整函数控制依赖这些信息。|
|SL651 位置与编码|相同值，排序后分发|保留 `GUIDE/0`、length/digits `0/0`、guide/encoding 和 response 标志；OFFSET 从包含流水号/时间的重组体零基偏移计算，不改 `edge.proto` 位置字段。|
|元素与函数顺序|Collector 地址排序、Edge ID 排序；Redis Set 再按 ID 排序|按配置数组顺序保存；SL651 先按 funcs 顺序，再普通 elements、responseElements 各自顺序。工业轮询和 SL651 解码依次消费向量，完整函数元数据不能丢失；Modbus/S7 自己的采集分组仍按协议地址合并，不把展示顺序当作线协议读取地址。|
|同 pointId 跨 SL651 函数|Edge 保留各函数项，Collector 同名 Hash 覆盖；命令首个 UP 项可能遮挡 DOWN|原生运行定义保留每个 occurrence，现有 element Hash 的字段按全局数组 ordinal 限定；读取只 HMGET 当前 ordinal 的字段，不扫描/复用其他函数。外部 pointId、`element:` / `response:` configKey 和 Redis key 字符串不变。|
|边缘命令准备|另有第三份 JSON 展开：S7 BOOL、SL651 length=1、DLT645 digits=0，可写文本和快读范围另行解释|在既有授权与已应用配置检查之后，直接复用同一 configuration 投影及快读参数，不让命令验证与实际下发定义分叉。|
|读取/上报与快读|Collector 整数、Edge ceil；快读仅 Edge 钳制|API 本就要求整数读取间隔，缺省 300；共享投影不再 ceil 非法小数。快读统一保留原 Edge duration `[0,3600]`、interval `[1,3600]`，缺省 `60/1`；Collector 的 Modbus、S7、MC、FINS、DLT645 共用 `scheduling.protocol.h::FastReadWindow`（见下文“协议配置的基础设置”）。`io_interval_ms=0` 和已有兼容调度注释不变。|
|在线超时与存储|重复解析；存储仅服务端使用|online_timeout 仍为整数、缺省 300，不做 ceil；storagePolicy 缺省 `report`，保持 `report/change`；storageIntervalSeconds 缺省 0（不限），只在平台入库生效，不向固件消息注入新字段。|
|心跳/注册包|Edge 曾不做 Collector 的模式限制|依据 `modules/device/device.types.h` 校验，仅 TCP Server 且非 SL651 保留包；Edge 注册仍被数据库强制 OFF，Protobuf 已移除的字段 23 继续 reserved，不恢复它。|
|停用/执行目标|Collector 排除停用，Edge 要下发停用状态|这是执行边界而非协议缺省：Collector 只取启用的 collector 设备/链路/模型；Edge 保留本节点停用对象并发送 enabled=false；完整实时点位读模型仍包含所有未删除设备。删除关联对象不再执行。|
|MQTT|无 Edge 对应协议枚举|保持 Collector-only；点位保留 JSON field、unit 空串、writable=false、size=65535 和原数组顺序，不生成 PROTOCOL_UNSPECIFIED 配置。|

SL651 的普通要素和应答要素使用同一个 `position` 配置字段：`positionMode` 为 `GUIDE`（或省略）时，值是十六进制引导符字符串；为 `OFFSET` 时，值是从重组正文流水号首字节起算的零基整数偏移。旧版配置文件导入时将历史 `guideHex` / `byteOffset` 按定位方式合并。设备模型投影将该字段转换为现有引导符和偏移字段，EdgeNode 的 Protobuf 协议不变。管理 API 直接写入须使用新字段；导入转换会丢弃当前定位方式未使用的旧字段值。

历史空定位模式按引导符处理。固定位置缺少旧偏移时沿用 0，显式的非法值保留以便修正。配置投影遇到非法定位时记录设备和模型标识，并停用该设备的采集和控制配置。EdgeNode `0.3.70` 仍使用 `guide = 9`、`fixed_position = 12` 和 `byte_offset = 13`，下发前检查固件的 64 KiB 重组正文上限和可写偏移下限 8。节点已应用的快照继续按原版本保留，修正异常配置并保存后下发新版本，也可手动同步节点以重新生成快照。

### 协议配置的基础设置

所有协议配置（设备型号）弹窗使用同一“基础设置”区块，字段名称、顺序、单位、范围、缺省值、前端 schema 与后端校验一致；协议私有设置（S7 握手/探测超时、MC 监视定时器、Modbus 组包、MQTT 时间源等）仍在各自区域。

|字段|config 键|范围（秒，整数）|缺省|适用协议|
|---|---|---|---|---|
|名称 / 启用 / 备注|顶层 `name` / `enabled` / `remark`|名称 1–64，备注 ≤500|启用|全部|
|采集间隔|`readInterval`|1–3600|300|Modbus、S7、MC、FINS、DLT645、ExternalIO|
|写入后快读时长|`commandFastReadDuration`|0–3600，0 关闭|60|Modbus、S7、MC、FINS、DLT645|
|快读间隔|`commandFastReadInterval`|1–3600|1|同上|
|存储策略|`storagePolicy`|`report` 每次上报 / `change` 数据变化时|`report`|全部|
|存储间隔|`storageIntervalSeconds`|0–86400，0 不限|0|全部|

- 后端对任何协议中出现的上述数值字段按同一规则校验（`readInterval` 与快读字段兼容既有的十进制整数字符串写法；`storageIntervalSeconds` 只接受 JSON 整数），已退役的 `storageInterval` 仍拒绝。SL651、MQTT 为设备自报协议，没有采集间隔；ExternalIO 的 DO 命令不携带快读参数，因此不提供快读。数据库约束 `ck_protocol_config_storage_policy`（`service/config/migrations/0001_initial/devices.h`）同时校验 `storageIntervalSeconds`；缺省等同 0。
- 独立 ExternalIO 设备的 `readInterval` 经 `DeviceConfig.report_interval_sec` 下发给固件作为采样上报周期；附加 ExternalIO 方案随宿主设备调度。
- 快读：写命令回读完成时按 `commandFastReadDuration` 打开窗口，窗口内轮询周期取 `commandFastReadInterval`，窗口外取 `readInterval`。MC、FINS、DLT645 在命令后立即重新轮询；Modbus、S7 把已排定的下一次常规轮询改按快读间隔重新排定。Edge 设备沿用 `DeviceConfig` / `CommandRequest` 中已有的快读字段。

### 存储间隔

存储间隔只影响测点历史表 `device_data`（原始采集报文记录于 `device_data_acquisition` 超表）；最新值、在线状态、派生值计算、告警与 SSE 仍处理每个样本。判定在 History 消费者的同一条入库语句内完成：

- 存储流：同一设备的主协议样本、附加 ExternalIO 方案样本（按样本模型 ID 区分）与平台派生值样本（`source=derived`）各自独立计数，附加 ExternalIO 使用方案自己的存储策略与存储间隔。锚点保存在 `device_data_storage_state(device_id, stream, last_stored_at)`，即该流最近一条落库历史的观测时间。
- 候选：`report` 的每个样本；`change` 只有任一点位与前一观测不同的样本。候选在间隔为 0、该流尚无锚点，或观测时间不早于“锚点 + 间隔”时落库，并把锚点推进到该观测时间；`change` 必须同时满足“有变化”与“间隔已到”。
- 同一批的多条样本按存储流分组，按观测时间、记录 ID、批内顺序逐条判定，每条落库都推进锚点，后续样本与新锚点比较，而不是只与批前状态比较。观测时间早于“锚点 + 间隔”的迟到样本不落库。
- `history_only` 样本（配置代次已变化的积压采样、历史派生值重算）保持原语义：不受存储策略与存储间隔约束，也不推进锚点，因为它们回填的是当时配置下的历史，按当前间隔筛除会丢失补传数据。
- 并发：入库前按设备取 advisory 事务锁（与既有顺序一致），同一设备的批次串行判定；锚点只被更晚的观测时间覆盖。

### 管理端历史分页

`GET /v1/devices/{id}/history` 指定 `startTime`、`endTime`，按 `page`、`pageSize`（1–100）跳页，按上报时间和记录 ID 倒序排列。连续读下一页时保留设备、范围和页大小，递增 `page`，将上一页末行的 `reportTime` 和 `id` 原样作为 `cursorReportTime` 和 `cursorId` 一起传回。UTC 时间可能带 6 位小数，不要转成毫秒再拼接。游标不接受首页或不分页请求。

游标定位后只读更早的记录，`total` 和 `totalPages` 仍统计本次查询时整个范围，跨请求不冻结快照。游标记录已被移除或不属于当前范围时返回 HTTP 400，可去掉游标按页码重新查询。省略分页和游标参数时按时间升序返回整个范围，超过 50,000 条须缩小范围或分页。

### 重复点位的控制与最新值

SL651 采集和响应先按收到帧的 function_code / direction / response 选择 occurrence；同一外部 pointId 可以跨函数出现，不被持久化 Hash 合并。完整函数命令按配置顺序选择首个 **请求 ID 与全部普通 DOWN 要素逐项完整匹配、且不含 JPEG** 的函数，返回值保持请求顺序，UP / response 项不遮挡该函数；缺项、跨不相容函数、重复请求 ID 等仍按既有命令错误处理。不根据值内容猜测另一个函数；同一函数中重复 ID 也不能通过重复请求 ID 绕过原有完整函数检查。

实时点位目录按 pointId 聚合：位置取首次出现，名称/单位按最后配置的可展示 UP 定义覆盖。latest Hash 的既有控制能力视图还包含 DOWN / response，初始化/配置刷新按 funcs 顺序、普通要素后接响应要素顺序逐项刷新，同 ID 最后一个定义的元数据生效；这与仅展示 UP 的点位目录是不同执行边界，不人为混为一份重复显示的点位。原生运行定义和固件配置仍保留全部 occurrence。收到遥测时仍使用既有 latest Lua：较新的 observed_at 覆盖，时间相同时按进入 parsedStream 的发布顺序（`sequence`）后发布者覆盖，未经 parsedStream 的边缘原始遥测按到达顺序覆盖，较旧帧不覆盖；`device_latest_value` 按（observed_at、sequence、record_id）同样裁决；被接受帧的值、名称、单位来自该帧选中的函数定义，不新增“按函数”拆分的外部点位。

能力边界：`edge.proto` 的 `CommandRequest` 只有 element_id / expected 值和时限等字段，没有 function_code / 原始命令帧。多个 DOWN 函数具有完全相同 ID 集合时，平台选择配置顺序首个完整函数；Collector 的真实命令编码可验证此规则，但不可达固件对此歧义集合的查找实现 **未验证**。不新增 selector、不拒绝原配置输入，也不宣称已证明该歧义硬件命令端到端选择。


### 配置签名和升级影响

Edge 配置 SHA 由投影统一后的默认值、按 link/id 排列的设备、按配置数组排列的函数/点位及跟随设备输出的元素共同决定。SHA 算法、Protobuf 字段号、确定性序列化和 revision 参与计算的规则不变。相同 revision 和相同投影的重放字节/SHA 必须一致；不同 revision 的 SHA 不能当作纯配置内容哈希比较。

Collector 内部版本化 Redis 快照的 `:devices`、`:elements` 从 Set 改为 List；同一现有 element Hash 的字段增加 occurrence ordinal 前缀（例如 `0:id`、`3:function_code`），Redis key 字符串不变。`ordered-device-model-occurrences-v1` 参与内容签名，确保旧 Set / 无 ordinal Hash 版本绝不被复用；这属于同一次已批准配置重载内的内部格式变更。相同内容后续继续去重。共享 Redis 的所有旧进程停止后统一切换，各新进程必须在启动 Collector 前完成初始化认领与新快照投影；不支持新旧二进制混跑或把 active 指针恢复到旧格式。投影全部写完才切换 active，失败前旧指针保持不动且新 Collector 不启动；已完成的旧版本只按原 grace 窗口清理，不是读取回退来源。旧二进制回退需要恢复同次数据库/Redis 备份或在旧进程接入前重新生成旧格式快照，不能只切换二进制。

证据边界：可复核来源为本仓库协议解码器、Protobuf、接口校验和行为测试；边缘固件源码不在本仓库，本文不宣称已完成固件侧源码核对或实机刷机验收，保留现有 `0.3.70` 线协议和兼容路径，不从仓库外未核实实现推断新能力。


## 验证

`tests/integration/mqtt/mqtt-integration.ts` 验证原始 MQTT 采集值、派生值入库、原始控制值及设备回执，由 `ctest -L integration` 运行（见 `docs/build.md`）。原生解码和协议帧由 CTest 覆盖。

`device-model-projection` CTest 验证七协议的缺省/null/显式值、精确整数 token、数组顺序、SL651 空函数与响应、完整实时点位、六协议 Protobuf 字段和同 revision SHA；`device-model-projection-integration` 通过真实 HTTP、PostgreSQL、Redis、SSE 和模拟节点 WebSocket 验证七协议配置投影、停用设备/模型/链路、模型修改和同 revision 断线重放。集成测试会区分接口允许的配置与 SQL 导入的历史缺省形状，不放宽管理 API 校验。运行方式为 `ctest --test-dir build -R device-model-projection --output-on-failure`（需 `docs/build.md` 中的本地测试数据库和 Redis）。

公式函数库由 `expression` CTest 覆盖每个函数的取值、边界、定义域错误、参数个数与级别计算；`device-model-projection` 验证下发按节点级别拒绝；`tests/integration/protocol/protocol-http-integration.ts` 对前端目录的每个示例、参数个数与级别调用 `validate-expression` / `test-expression` 比对；`tests/integration/derived/derived-function-level-integration.ts` 以模拟节点验证旧固件拒绝保存、级别 2 节点保存并下发、设备迁移与模型修改被拒、固件降级后拒绝下发；`tests/integration/derived/derived-points-integration.ts` 与 `tests/integration/sync/data-sync-integration.ts` 验证 Collector 链路和数据同步使用扩展函数的计算结果。
