# VPN Hub 内核接口隔离

WireGuard 接口（`VPN_HUB_INTERFACE`）和 nftables 表 `inet iot_vpn` 都属于主机级全局资源。同一主机上的所有 Worker 共用它们。本文说明谁有权修改它们、如何串行、按什么粒度执行，以及失败后如何自愈。

## 谁有权修改

- `service/features/vpn/vpn.processor.h` 中的 `VpnHubProcessor` 负责对账、内核操作和业务持久化。每个 Worker 都有自己的 `VpnHubRuntime`，共享同一个 Hub 的只读配置和操作协调状态。同 Worker 的 `VpnControlPort` 直接调用处理器，不通过运行时转发。
- `wireguard::controller()` 是 `thread_local` 对象。netlink socket 每次调用时打开，Worker 之间不共享内核句柄。
- 管理模块通过同 Worker 的 `VpnControlPort` 请求对账、同步路由或下发 Edge 配置，不直接触碰内核。
- 节点网络快照、VPN 配置结果分别与 `edge-capability`、`edge-config-result` 待办在同一事务提交。Outbox 提交认领后通过端口投递，失败按单条事件退避重试。能力通知只对当前会话和公钥生效，配置结果只更新匹配版本。

## 如何串行

- 同一时刻只允许一次 Hub 对账，其他请求在各自 Worker 等待完成事件。Linux 上，在读取待应用状态前独占当前网络命名空间的内核操作权，直至应用结束。数据库事务不等待 Redis、WireGuard 或防火墙。
- 桌面回收在短事务中依次取得 `kVpnReconciliation`、`kVpnAddressAllocation`。撤销时同时生成 `release_id`，清理内核成功后只确认本次读取的释放标识；失败、超时或迟到的确认不能释放其他连接的地址。
- 模块侧地址分配和路由映射取 `kVpnAddressAllocation`，提交后再调用同 Worker 的 `VpnControlPort`。
- 创建 Edge Peer 时先以 `revoked` 状态提交新行（占用地址），映射路由后再在新事务中重新激活；复用已撤销的行时同样先映射再激活。对账和 `edge-capability` 都不会装入 `revoked` Peer 的密钥，所以映射失败时 Hub 上不会出现半创建的 Peer；新行随后被删除（仅当仍为 `revoked`）。

## 执行粒度与调度

- Peer、有效路由、桌面选择、用户授权或会话发生变化时触发对账。`edge-capability` 激活 Peer 后也会对账。配置回执只有在改变路由有效状态时才触发更新；重复回执、单独修改错误说明和无关的页面刷新不会触发。
- 启动时从数据库中的 Peer、`release_id` 和 Redis 中的真实桌面会话租约恢复。授权变更、Peer 撤销由提交它们的 Worker 触发；在途对账期间到达的新变化留给下一轮。
- 执行对账的 Worker 按最近的会话或闲置截止时间等待，失败后在本地退避重试。其他 Worker 接手后，旧截止失效。没有待处理的截止时不查询数据库或 Redis，不维护 Redis 调度键或认领租约。
- `VPN_HUB_ENABLED=false` 关闭内核接口配置，不关闭 `VpnControlPort`、桌面租约回收或 Edge 需求同步。显式撤销仍须清理旧密钥后才能释放地址。

## Edge 配置下发

静态配置必须有有效 IPv4 和前缀；DHCP 客户端在取得租约前可以没有地址。自动同步遇到断链、地址丢失或不可映射的网段时暂停对应路由，保留虚拟网段分配。网络变化上报后重新核对映射，不自动启用管理员停用的路由。手动创建或同步时若没有可映射的桥接 LAN，仍返回 `21008`。

同一连接重复上报能力时，未变化的 VPN 配置不会打断正在执行的任务，也不会重复下发已成功的版本。切换启停状态、桥接网段变化或密钥轮换时，节点逐个执行新配置，排队期间已被取代的版本不再发送。新连接上报能力后恢复当前配置；管理员仍可手动重新下发。

手动配置和撤销先提交版本及操作人，任务在同一版本下恢复，避免前台和后台重复下发。已发送的配置 60 秒未获确认时，连接所属 Worker 复核任务、当前版本及会话租约；仍有需求时才生成新版本。迟到回执不能覆盖新版本。

## Handshake 写库时机

`vpn_peer.last_handshake_at` 在真实完整对账结束时根据内核报告更新，触发点包括显式 `reconcile`、`edge-capability`、启动恢复和失败重试；不再为刷新该字段周期性执行内核及数据库对账。

## 失败自愈

- 内核、防火墙或 Peer 清单读取失败时记录异常，在本地退避重试；显式 `reconcile` 失败仍向调用方返回 21005。成功不另设周期扫描。
- 对账权转移时旧的本地截止失效。进程重启从真实会话租约、待释放地址和未完成的配置恢复，不依赖持久化调度器。
- 桌面会话正常续期只更新租约，不重写内核或防火墙。Edge 首次预留的地址在 45 秒内没有激活时回收；正式撤销的 Peer 仍保留身份和下发进度。激活时复核最新节点能力、公钥和配置版本。
- 移除 Peer 时只做格式校验（`validKey`），这样接口上任何已存在的密钥都能被移除。授予访问时要求 `validManagedKey`：全零密钥是低阶点，永远无法完成握手；全零私钥是公开已知的，因此 Hub 私钥同样拒绝全零值。桌面端与边缘节点的 WireGuard 私钥均在客户端/节点本地生成并持久化，平台仅接收并校验 `publicKey`，不再由服务端生成或下发客户端私钥。

## 管理模块的数据访问边界

- `modules/vpn/` 下各子业务的实体列保持通过所属实体的 `column_index<"...">()`、`columns_type` 与列描述 `name.view()` 引用；这是实体类型化，不是裸列名，并保持既有 MSVC 协程编译兼容性。派生查询中的 `route` 是计算结果列，使用具名常量，不伪装成实体字段。系统管理模块的排序和更新赋值同样引用实体列。
- 网络地址解析直接使用 `service::utils::network`，共享 VPN 网段直接使用 `service::message::vpn`，不经本地别名或再导出。
- Controller 的权限复核通过 middleware 的 Worker 认证端口；`features/` 可直接复用 `modules/` 的实体和公开 Service，管理模块通过 `VpnControlPort` 调用同 Worker 的 VPN 后台能力。第三方命令直接使用 device 所属命令请求和响应类型，不另设相同类型的别名。
