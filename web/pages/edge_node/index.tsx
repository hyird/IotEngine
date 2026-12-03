import {
    ApartmentOutlined,
    CheckOutlined,
    HolderOutlined,
    CloudServerOutlined,
    CodeOutlined,
    DeleteOutlined,
    DownloadOutlined,
    EditOutlined,
    EyeOutlined,
    GlobalOutlined,
    PlusOutlined,
    ReloadOutlined,
    SyncOutlined,
    UploadOutlined,
} from '@ant-design/icons';
import {
    closestCenter,
    DndContext,
    DragOverlay,
    KeyboardSensor,
    PointerSensor,
    useSensor,
    useSensors,
    type DragEndEvent,
} from '@dnd-kit/core';
import {
    arrayMove,
    rectSortingStrategy,
    SortableContext,
    sortableKeyboardCoordinates,
    useSortable,
} from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';
import { FitAddon } from '@xterm/addon-fit';
import { WebglAddon } from '@xterm/addon-webgl';
import { Terminal } from '@xterm/xterm';
import {
    Alert,
    App,
    Button,
    Descriptions,
    Divider,
    Drawer,
    Dropdown,
    Empty,
    Flex,
    Form,
    Input,
    InputNumber,
    Modal,
    Popconfirm,
    Progress,
    Result,
    Select,
    Skeleton,
    Space,
    Switch,
    Table,
    Tabs,
    Tag,
    Tooltip,
    TreeSelect,
    Upload,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import {
    createContext,
    memo,
    useCallback,
    useContext,
    useEffect,
    useLayoutEffect,
    useMemo,
    useState,
} from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { SortableGroupHandle, SortableGroupList } from '@/components/sortable_group_list';
import type { GroupFormValues } from '@/components/group_form_modal';
import { GroupTreePanel } from '@/components/group_tree_panel';
import { LiveQueryError } from '@/components/live_query_error';
import { VirtualGrid } from '@/components/virtual_grid';
import { useAuthStore } from '@/store/auth_store';
import { usePermissions } from '@/hooks/use_permission';
import {
    dtuTraceHex,
    persistEdgeNodeOrder,
    sortEdgeNodes,
    isGatewayUpgradeError,
    useModbusGateway,
    useModbusGatewayPoints,
    useReorderModbusGateway,
    useConfigureModbusGateway,
    useDtuChannels,
    useDtuDelete,
    useDtuSave,
    useEdgeGroupDelete,
    useEdgeGroupSave,
    useEdgeGroupTree,
    useEdgeIo,
    useEdgeVpn,
    useEdgeVpnPeerCreate,
    useEdgeVpnPeerRevoke,
    useEdgeVpnPeerSync,
    useEdgeVpnRouteUpdate,
    useIoControl,
    windowsClientDownloadUrl,
} from './edge_node.service';
import type { Edge, EdgeVpn } from './edge_node.types';
import { ManagedNetworkControls, SwitchModePreview } from './managed_network_controls';
import '@xterm/xterm/css/xterm.css';
import type { CSSProperties, ReactNode } from 'react';
import { useRef } from 'react';
import type { DeviceCardItem } from '@/components/device_card';
import DeviceCard from '@/components/device_card';
import { PageContainer } from '@/components/page_container';
import { formatDateTime } from '@/utils/date_time';
import { createUuid } from '@/utils/uuid';
import { validateForm } from '@/utils/validation';
import {
    dtuAsciiPacketSchema,
    dtuChannelSchema,
    firmwareUpgradeSchema,
    networkInterfaceSchema,
    networkSchema,
    modbusGatewaySchema,
    nodeNameSchema,
    serialSettingsSchema,
} from './edge_node.schema';
import {
    buildEdgeNodeGroupView,
    normalizeReportedNetwork,
    physicalNetworkInterfaces,
    serialPayloadHex,
    useAssignEdgeNodeGroup,
    useConfigureEdgeNetwork,
    useDeviceConfigSyncMutation,
    useEdgeDeleteMutation,
    useEdgeDetail,
    useEdgeInventory,
    useEdgeLogs,
    useEnrollmentMutation,
    useFetchEdgeConfiguration,
    useFirmwareUpgradeMutation,
    useMobileOperatorName,
    useRenameEdgeNode,
    useSerialDebug,
    useSetEdgeLogLevel,
    useTerminalSession,
} from './edge_node.service';

const EMPTY_GROUPS: Edge.GroupTreeItem[] = [];
const EMPTY_NODES: Edge.Node[] = [];

// 详情中的表格共用下半部分 Tabs 内容区的纵向滚动，仅保留表格横向滚动。
const EdgeDetailTableStickyContext = createContext<
    { getContainer: () => HTMLElement | Window } | undefined
>(undefined);
const toGroupFormValues = (group: Edge.GroupTreeItem): GroupFormValues => ({
    id: group.id,
    name: group.name,
    parentId: group.parentId || undefined,
    sortOrder: group.sortOrder,
    status: group.status,
    remark: group.remark,
});

const statusLabels: Record<
    string,
    {
        color: string;
        text: string;
    }
> = {
    pending: { color: 'processing', text: '等待节点上报公钥' },
    active: { color: 'success', text: '已启用' },
    revoked: { color: 'error', text: '已撤销' },
    error: { color: 'error', text: '错误' },
    disabled: { color: 'default', text: '已停用' },
};
function vpnStatusTag(status: string) {
    const item = statusLabels[status] ?? { color: 'default', text: status || '-' };
    return <Tag color={item.color}>{item.text}</Tag>;
}
function peerName(node: Edge.Node) {
    return `${node.name || node.hostname || node.imei} VPN`;
}
type RouteFormValues = Pick<EdgeVpn.RouteDto, 'virtualCidr'>;
const VPN_MODAL_Z_INDEX = 1100;
export function EdgeVpnPanel({ node, scope }: { node: Edge.Node; scope: Edge.EventScope }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { has } = usePermissions();
    const canQuery = has('iot:vpn:query');
    const canAdd = has('iot:vpn:add');
    const canEdit = has('iot:vpn:edit');
    const canRevoke = has('iot:vpn:revoke');
    const dataQuery = useEdgeVpn(scope, canQuery && Boolean(scope.vpn));
    const data = dataQuery.data;
    const peer = data?.peers.find((item) => item.peerType === 'edge' && item.status !== 'revoked');
    const network = data?.networks[0];
    const [routeOpen, setRouteOpen] = useState(false);
    const [editingRoute, setEditingRoute] = useState<EdgeVpn.Route | undefined>();
    const [routeForm] = Form.useForm<RouteFormValues>();
    const peerCreate = useEdgeVpnPeerCreate();
    const peerSync = useEdgeVpnPeerSync();
    const peerRevoke = useEdgeVpnPeerRevoke();
    const routeUpdate = useEdgeVpnRouteUpdate();
    const bridgeNetworks = node.networks?.filter(
        (item) => item.bridge && item.ipv4 && item.prefixLength >= 1 && item.prefixLength <= 30
    );
    useEffect(() => {
        if (!routeOpen) return;
        if (editingRoute) routeForm.setFieldsValue({ virtualCidr: editingRoute.virtualCidr });
    }, [editingRoute, routeForm, routeOpen]);
    const routeColumns = useMemo<ColumnsType<EdgeVpn.Route>>(
        () => [
            { title: 'LAN 接口', dataIndex: 'lanInterface', width: 120 },
            { title: '真实网段', dataIndex: 'targetCidr', width: 140 },
            { title: '虚拟网段', dataIndex: 'virtualCidr', width: 140 },
            {
                title: '模式',
                dataIndex: 'mode',
                width: 90,
                render: (value: EdgeVpn.RouteMode) => (value === 'nat' ? 'NAT' : '路由'),
            },
            {
                title: '状态',
                dataIndex: 'status',
                width: 150,
                render: (value: string, item) =>
                    item.lastError ? (
                        <span title={item.lastError}>{vpnStatusTag(value)}</span>
                    ) : (
                        vpnStatusTag(value)
                    ),
            },
            {
                title: '操作',
                key: 'actions',
                width: 130,
                render: (_, item) => (
                    <Space size={0}>
                        {canEdit && (
                            <Button
                                type="link"
                                size="small"
                                onClick={() => {
                                    setEditingRoute(item);
                                    setRouteOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                    </Space>
                ),
            },
        ],
        [canEdit]
    );
    if (!canQuery) {
        return <Alert type="warning" showIcon message="您没有 VPN 查询权限" />;
    }
    const supportsVpn = node.capability.vpn?.supportsVpn === true;
    const hasBridgeNetwork = Boolean(bridgeNetworks?.length);
    const closeRoute = () => {
        if (!routeUpdate.isPending) {
            setRouteOpen(false);
        }
    };
    return (
        <div className="space-y-4">
            {!supportsVpn && (
                <Alert
                    type="warning"
                    showIcon
                    message="当前节点未上报 WireGuard 能力"
                    description="请将节点代理升级到支持 VPN 的版本；旧节点仍可正常使用其他功能。"
                />
            )}
            {supportsVpn && !hasBridgeNetwork && (
                <Alert
                    type="warning"
                    showIcon
                    message="当前节点没有可映射的桥接 LAN"
                    description="请先让 EdgeNode 上报桥接网段，VPN 会根据该网段自动生成等长的虚拟映射。"
                />
            )}
            <LiveQueryError
                error={dataQuery.error ?? dataQuery.connectionError}
                retry={dataQuery.refetch}
                loading={dataQuery.isFetching}
            />
            <Flex justify="space-between" align="center" gap={12} wrap>
                <div className="flex items-center gap-1.5">
                    <div className="font-medium text-slate-800">节点 VPN 能力 · iot-server</div>
                    <HelpTip title="使用 iot-server 的 WireGuard Server。真实 LAN、桥接接口和掩码由节点上报；开启能力后预先分配节点地址和虚拟网段；客户端开启 VPN 并选中该节点时才启动隧道，最后一个客户端停止使用后关闭隧道并保留分配结果。" />
                </div>
                <Space wrap>
                    <Button
                        icon={<ReloadOutlined />}
                        loading={dataQuery.isFetching}
                        onClick={() => void dataQuery.refetch()}
                    >
                        刷新
                    </Button>
                    {!peer && canAdd && (
                        <Button
                            type="primary"
                            icon={<CloudServerOutlined />}
                            loading={peerCreate.isPending}
                            disabled={!supportsVpn || !data?.networks.length || !hasBridgeNetwork}
                            onClick={() =>
                                peerCreate.mutate({
                                    peerType: 'edge',
                                    edgeNodeId: node.id,
                                    name: peerName(node),
                                })
                            }
                        >
                            开启 VPN 能力
                        </Button>
                    )}
                </Space>
            </Flex>

            {dataQuery.isLoading ? (
                <Skeleton active paragraph={{ rows: 4 }} />
            ) : !data?.networks.length ? (
                <Empty description="默认 iot-server VPN 网络尚未就绪" />
            ) : (
                <>
                    <Descriptions bordered size="small" column={{ xs: 1, sm: 2, lg: 4 }}>
                        <Descriptions.Item label="VPN 网络">
                            {network?.name ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="Overlay">
                            {network?.overlayCidr ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="节点地址">
                            {peer?.assignedIpv4 ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="VPN 能力">
                            {peer ? <Tag color="green">已开启</Tag> : <Tag>未开启</Tag>}
                        </Descriptions.Item>
                        <Descriptions.Item label="Peer 配置状态">
                            {peer ? vpnStatusTag(peer.status) : '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="Agent / WireGuard" span={2}>
                            {node.capability.vpn?.agentVersion || '-'} /{' '}
                            {node.capability.vpn?.wireguardVersion || '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="配置版本">
                            {peer?.configRevision ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="公钥">
                            {node.capability.vpn?.publicKey || peer?.publicKey || '-'}
                        </Descriptions.Item>
                    </Descriptions>

                    {peer && (
                        <Flex justify="end" gap={8} wrap>
                            {canEdit && (
                                <Button
                                    icon={<SyncOutlined />}
                                    loading={peerSync.isPending}
                                    onClick={() => peerSync.mutate(peer.id)}
                                >
                                    重新下发配置
                                </Button>
                            )}
                            {canRevoke && peer.status !== 'revoked' && (
                                <Popconfirm
                                    title="确认关闭当前节点的 VPN 能力吗？"
                                    description="关闭后客户端无法使用该节点，当前 Peer 和地址分配将被撤销。"
                                    onConfirm={() => peerRevoke.mutate(peer.id)}
                                >
                                    <Button danger loading={peerRevoke.isPending}>
                                        关闭 VPN 能力
                                    </Button>
                                </Popconfirm>
                            )}
                        </Flex>
                    )}

                    <Flex justify="space-between" align="center" gap={12}>
                        <span className="text-sm font-medium text-slate-800">LAN 路由映射</span>
                    </Flex>
                    <Table
                        rowKey="id"
                        size="small"
                        pagination={false}
                        columns={routeColumns}
                        dataSource={peer ? data.routes : []}
                        locale={{ emptyText: peer ? '暂无路由映射' : '请先开启节点 VPN 能力' }}
                        scroll={{ x: 'max-content' }}
                        sticky={detailTableSticky}
                    />
                </>
            )}

            <FormModal
                open={routeOpen}
                title="修改虚拟网段"
                onCancel={closeRoute}
                afterClose={() => setEditingRoute(undefined)}
                onOk={() => routeForm.submit()}
                confirmLoading={routeUpdate.isPending}
                destroyOnHidden
                zIndex={VPN_MODAL_Z_INDEX}
            >
                <Form
                    form={routeForm}
                    layout="vertical"
                    onFinish={(values) => {
                        if (!editingRoute) return;
                        routeUpdate.mutate(
                            { id: editingRoute.id, data: values },
                            { onSuccess: closeRoute }
                        );
                    }}
                >
                    <Descriptions bordered size="small" column={1} className="mb-4">
                        <Descriptions.Item label="桥接接口">
                            {editingRoute?.lanInterface ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="真实 LAN">
                            {editingRoute?.targetCidr ?? '-'}
                        </Descriptions.Item>
                        <Descriptions.Item label="模式">NAT（自动）</Descriptions.Item>
                    </Descriptions>
                    <Form.Item
                        name="virtualCidr"
                        label="虚拟 LAN 网段"
                        tooltip="真实 LAN、桥接接口、掩码和 NAT 模式由 EdgeNode 自动确定；只允许修改虚拟网段网络号，且必须与真实 LAN 使用相同掩码并保持全局唯一。"
                        rules={[
                            { required: true, message: '请输入虚拟 LAN 网段' },
                            {
                                pattern: /^172\.\d{1,3}\.\d{1,3}\.\d{1,3}\/\d{1,2}$/,
                                message: '请输入 172.0.0.0/8 范围内的网络 CIDR',
                            },
                        ]}
                    >
                        <Input placeholder="172.168.1.0/24" />
                    </Form.Item>
                </Form>
            </FormModal>
        </div>
    );
}

type NetworkDraftItem = Edge.NetworkConfig & {
    sourceName?: string;
    original: boolean;
    dirty: boolean;
    up?: boolean;
};
const DHCP_SERVER_LABEL = 'DHCPv4 服务器';
const dhcpServerColumn = {
    title: DHCP_SERVER_LABEL,
    dataIndex: 'dhcpServer',
    render: (value: boolean | undefined) =>
        value === undefined ? '未上报' : value ? '已开启' : '已关闭',
};
const EDGE_CARD_GRID_CLASS =
    'grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';
const EDGE_DETAIL_DRAWER_Z_INDEX = 1000;
const EDGE_ACTION_MODAL_Z_INDEX = EDGE_DETAIL_DRAWER_Z_INDEX + 100;
function groupSelectOptions(groups: Edge.GroupTreeItem[]): {
    value: string;
    title: string;
    disabled: boolean;
    children?: ReturnType<typeof groupSelectOptions>;
}[] {
    return groups.map((group) => ({
        value: group.id,
        title: group.name,
        disabled: group.status === 'disabled',
        children: group.children?.length ? groupSelectOptions(group.children) : undefined,
    }));
}
function statusTag(status: string) {
    const map: Record<
        string,
        {
            color: string;
            text: string;
        }
    > = {
        pending: { color: 'processing', text: '待处理' },
        approved: { color: 'success', text: '已批准' },
        rejected: { color: 'error', text: '已拒绝' },
        applied: { color: 'success', text: '已应用' },
        succeeded: { color: 'success', text: '成功' },
        accepted: { color: 'processing', text: '已接收' },
        running: { color: 'processing', text: '执行中' },
        failed: { color: 'error', text: '失败' },
        idle: { color: 'default', text: '未下发' },
    };
    const item = map[status] ?? { color: 'default', text: status || '-' };
    return <Tag color={item.color}>{item.text}</Tag>;
}
function logLevelTag(level: string) {
    const map: Record<string, string> = {
        debug: 'default',
        info: 'processing',
        warn: 'warning',
        error: 'error',
    };
    return <Tag color={map[level] ?? 'default'}>{level || '-'}</Tag>;
}
function networkDraftFromReported(
    item: Edge.Network,
    interfaces: Edge.NetworkInterface[]
): NetworkDraftItem {
    const binding = normalizeReportedNetwork(item, interfaces);
    return {
        operation: 'upsert',
        name: item.name,
        sourceName: item.name,
        mode: item.mode === 'static' ? 'static' : 'dhcp',
        device: binding.device,
        bridge: binding.bridge,
        bridgePorts: binding.bridgePorts,
        ip: item.mode === 'static' ? item.ipv4 : '',
        prefixLength: item.mode === 'static' ? item.prefixLength : 0,
        gateway: item.mode === 'static' ? item.gateway : '',
        dhcpServer: item.dhcpServer,
        original: true,
        dirty: false,
        up: item.up,
    };
}
function formatBytes(value: number) {
    if (value < 1024) return `${value} B`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
    return `${(value / 1024 / 1024).toFixed(1)} MiB`;
}
function validConfigTimestamp(value: number) {
    return value >= Date.UTC(2020, 0, 1);
}
function formatConfigVersions(active: number, desired: number) {
    const activeValid = validConfigTimestamp(active);
    const desiredValid = validConfigTimestamp(desired);
    if (activeValid && desiredValid && active === desired) return String(active);
    if (activeValid && desiredValid) {
        return `已应用 ${active} · 目标 ${desired}`;
    }
    if (desiredValid) return `${desired}（等待节点应用）`;
    if (activeValid) return `已应用 ${active}`;
    return '--';
}
function simStateText(state: Edge.Mobile['simState']) {
    const values: Record<Edge.Mobile['simState'], string> = {
        unknown: '未知',
        ready: '就绪',
        not_inserted: '未插卡',
        pin_required: '需要 PIN',
        puk_required: '需要 PUK',
        blocked: '已锁定',
    };
    return values[state] ?? '未知';
}
function mobileState(node: Edge.Node) {
    const mobile = node.mobile;
    if (!mobile.available) return '未检测到';
    if (mobile.simState !== 'ready') return `SIM ${simStateText(mobile.simState)}`;
    if (mobile.connected) return `已连接${mobile.ipv4 ? ` · ${mobile.ipv4}` : ''}`;
    return mobile.registered ? '已注册，未拨号' : '未注册';
}
function compactBytes(value: number) {
    if (value < 1024) return `${value}B`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)}KiB`;
    if (value < 1024 * 1024 * 1024) return `${(value / 1024 / 1024).toFixed(1)}MiB`;
    return `${(value / 1024 / 1024 / 1024).toFixed(1)}GiB`;
}
function trafficPair(traffic: Edge.TcpTraffic | undefined, period: 'daily' | 'monthly') {
    const format = (bytes: string | undefined) =>
        bytes === undefined || bytes === '' ? '-' : compactBytes(Number(bytes));
    return period === 'daily'
        ? `${format(traffic?.dailyUploadBytes)}|${format(traffic?.dailyDownloadBytes)}`
        : `${format(traffic?.monthlyUploadBytes)}|${format(traffic?.monthlyDownloadBytes)}`;
}
function buildNodeCardItems(
    node: Edge.Node,
    operatorName: (value: string) => string
): DeviceCardItem[] {
    const config = node.status.config;
    const outbox = node.status.outbox;
    const mobile = node.mobile;
    return [
        { key: 'hostname', label: '主机名', children: node.hostname || '-' },
        { key: 'architecture', label: '系统架构', children: node.architecture || '-' },
        { key: 'openwrt', label: 'OpenWrt', children: node.openwrtRelease || '-' },
        { key: 'operator', label: '运营商', children: operatorName(mobile.operator) || '-' },
        { key: 'mobileState', label: '4G 状态', children: mobileState(node) },
        {
            key: 'mobileSignal',
            label: '4G 信号',
            children: mobile.available
                ? `${mobile.signal.percent}%${mobile.signal.rssiDbm !== -1 ? ` · ${mobile.signal.rssiDbm} dBm` : ''}`
                : '-',
        },
        {
            key: 'iccid',
            label: 'ICCID',
            span: 2,
            children: mobile.iccid || '-',
        },
        {
            key: 'configVersion',
            label: '配置版本',
            children: formatConfigVersions(config.activeVersion, config.desiredVersion),
        },
        {
            key: 'outbox',
            label: '待传缓存',
            children: `${outbox.records ?? 0} 条 / ${formatBytes(outbox.bytes ?? 0)}`,
        },
        {
            key: 'dailyTraffic',
            label: '今日流量',
            children: trafficPair(node.status.tcpTraffic, 'daily'),
        },
        {
            key: 'monthlyTraffic',
            label: '本月流量',
            children: trafficPair(node.status.tcpTraffic, 'monthly'),
        },
        {
            key: 'dailyVpn',
            label: '今日 VPN',
            children: trafficPair(node.status.vpnTraffic, 'daily'),
        },
        {
            key: 'monthlyVpn',
            label: '本月 VPN',
            children: trafficPair(node.status.vpnTraffic, 'monthly'),
        },
        {
            key: 'vpnVirtualCidrs',
            label: 'VPN 网段',
            children: node.vpnVirtualCidrs?.length ? node.vpnVirtualCidrs.join('、') : '-',
        },
    ];
}
/** One inventory card; memoized so a node delta re-renders only that node's card. */
const EdgeNodeCard = memo(
    ({
        node,
        operatorName,
        onOpen,
        dragHandle,
    }: {
        node: Edge.Node;
        operatorName: (value: string) => string;
        onOpen: (node: Edge.Node) => void;
        dragHandle?: ReactNode;
    }) => {
        const status = node.status;
        const nodeTitle = node.name || node.hostname || '未命名节点';
        const firmwareActive =
            node.firmware.state === 'accepted' || node.firmware.state === 'running';
        return (
            <div className="flex flex-col">
                <DeviceCard
                    onClick={() => onOpen(node)}
                    ariaLabel={`查看边缘节点 ${node.name || node.hostname || node.imei}`}
                    title={
                        <div className="flex w-full min-w-0 flex-col gap-0.5">
                            <Flex
                                justify="space-between"
                                align="start"
                                gap={6}
                                className="w-full min-w-0"
                            >
                                {dragHandle}
                                <Tooltip title={nodeTitle}>
                                    <span className="min-w-0 flex-1 truncate whitespace-nowrap pr-1 text-left text-[13px] leading-4">
                                        {nodeTitle}
                                    </span>
                                </Tooltip>
                                <span className="flex shrink-0 items-center gap-1 [&_.ant-tag]:!m-0 [&_.ant-tag]:!rounded [&_.ant-tag]:!px-1.5 [&_.ant-tag]:!py-0 [&_.ant-tag]:!text-[11px] [&_.ant-tag]:!leading-[18px]">
                                    {statusTag(node.enrollmentStatus)}
                                    <Tag
                                        color={status.online ? 'success' : 'default'}
                                        className="!m-0 shrink-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                    >
                                        {status.online ? '在线' : '离线'}
                                    </Tag>
                                </span>
                            </Flex>
                            <div
                                className="truncate text-left text-[11px] font-normal leading-3.5 text-slate-400"
                                title={`IMEI：${node.imei}`}
                            >
                                IMEI：{node.imei}
                            </div>
                        </div>
                    }
                    subtitle={
                        <div className="flex w-full min-w-0 flex-col gap-0.5">
                            <div className="flex min-w-0 flex-wrap items-center gap-1">
                                <Tag
                                    color="blue"
                                    className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                >
                                    {node.model || '未知型号'}
                                </Tag>
                                <Tag
                                    color="purple"
                                    className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                >
                                    {node.softwareVersion || '未知版本'}
                                </Tag>
                            </div>
                            <div
                                className="truncate text-left text-[11px] leading-3.5 text-slate-400"
                                title={`上报时间：${formatDateTime(status.lastSeenAt)}`}
                            >
                                上报时间：{formatDateTime(status.lastSeenAt)}
                            </div>
                        </div>
                    }
                    items={buildNodeCardItems(node, operatorName)}
                    column={2}
                    extra={
                        <div className="flex w-full flex-col gap-1">
                            {firmwareActive && (
                                <Progress
                                    percent={node.firmware.progressPercent}
                                    size="small"
                                    status="active"
                                    format={() =>
                                        `${formatBytes(node.firmware.downloadedBytes)} / ${formatBytes(node.firmware.totalBytes)}`
                                    }
                                />
                            )}
                            <Flex
                                align="center"
                                justify="center"
                                gap={6}
                                className="w-full text-[11px] leading-4 text-slate-500"
                            >
                                <EyeOutlined />
                                <span>查看详情</span>
                            </Flex>
                        </div>
                    }
                />
            </div>
        );
    }
);
const nodeKey = (node: Edge.Node) => node.id;
interface NodeGridProps {
    nodes: Edge.Node[];
    disabled: boolean;
    onReorder: (ids: string[]) => Promise<boolean>;
    children: (node: Edge.Node, handle?: ReactNode) => ReactNode;
}

function SortableNode({
    node,
    ids,
    disabled,
    onReorder,
    children,
    focusRequested,
    onFocusRestored,
}: {
    node: Edge.Node;
    ids: string[];
    disabled: boolean;
    onReorder: NodeGridProps['onReorder'];
    children: NodeGridProps['children'];
    focusRequested: boolean;
    onFocusRestored: () => void;
}) {
    const sortable = useSortable({ id: node.id, disabled });
    const index = ids.indexOf(node.id);
    const handleRef = useRef<HTMLButtonElement>(null);
    const registerHandle = useCallback(
        (element: HTMLButtonElement | null) => {
            handleRef.current = element;
            sortable.setActivatorNodeRef(element);
        },
        [sortable.setActivatorNodeRef]
    );
    useLayoutEffect(() => {
        if (!focusRequested || disabled) return;
        const handle = handleRef.current;
        const focused = document.activeElement;
        if (handle && (!focused || focused === document.body || focused === handle)) {
            handle.scrollIntoView({ block: 'nearest', inline: 'nearest' });
            handle.focus({ preventScroll: true });
        }
        onFocusRestored();
    }, [disabled, focusRequested, onFocusRestored]);
    return (
        <div
            ref={sortable.setNodeRef}
            className="relative min-w-0 scroll-m-2 rounded-lg focus-within:ring-1 focus-within:ring-blue-400 motion-reduce:!transition-none"
            style={{
                transform: CSS.Translate.toString(sortable.transform),
                transition: sortable.transition,
                opacity: sortable.isDragging ? 0.35 : 1,
            }}
        >
            {children(
                node,
                <Dropdown
                    disabled={disabled}
                    trigger={['click']}
                    menu={{
                        items: [
                            { key: 'first', label: '移到分区首位', disabled: index === 0 },
                            { key: 'previous', label: '向前移动', disabled: index === 0 },
                            { key: 'next', label: '向后移动', disabled: index === ids.length - 1 },
                            {
                                key: 'last',
                                label: '移到分区末位',
                                disabled: index === ids.length - 1,
                            },
                        ],
                        onClick: ({ key, domEvent }) => {
                            domEvent.stopPropagation();
                            const target =
                                key === 'first'
                                    ? 0
                                    : key === 'last'
                                      ? ids.length - 1
                                      : index + (key === 'previous' ? -1 : 1);
                            void onReorder(arrayMove(ids, index, target));
                        },
                    }}
                >
                    <Button
                        ref={registerHandle}
                        type="text"
                        size="small"
                        icon={<HolderOutlined />}
                        disabled={disabled}
                        aria-label={`排序节点 ${node.name || node.imei}`}
                        data-node-sort-id={node.id}
                        title={
                            disabled
                                ? '搜索筛选中或保存期间暂不可排序'
                                : '拖动排序；空格抓取、方向键移动；点击选择移动位置'
                        }
                        className="!h-6 !w-6 shrink-0 !cursor-grab !p-0 active:!cursor-grabbing"
                        style={{
                            touchAction: 'none',
                            userSelect: 'none',
                            WebkitUserSelect: 'none',
                        }}
                        {...sortable.attributes}
                        {...sortable.listeners}
                        onClick={(event) => event.stopPropagation()}
                    />
                </Dropdown>
            )}
        </div>
    );
}

function EdgeNodeGrid({ nodes, disabled, onReorder, children }: NodeGridProps) {
    const sensors = useSensors(
        useSensor(PointerSensor, { activationConstraint: { distance: 4 } }),
        useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates })
    );
    const ids = useMemo(() => nodes.map(nodeKey), [nodes]);
    const [activeId, setActiveId] = useState<string>();
    const [reducedMotion, setReducedMotion] = useState(false);
    useEffect(() => {
        const preference = window.matchMedia('(prefers-reduced-motion: reduce)');
        const update = () => setReducedMotion(preference.matches);
        update();
        preference.addEventListener('change', update);
        return () => preference.removeEventListener('change', update);
    }, []);
    const activeNode = nodes.find((node) => node.id === activeId);
    const [announcement, setAnnouncement] = useState('');
    const [focusId, setFocusId] = useState<string>();
    const focusRestored = useCallback(() => setFocusId(undefined), []);
    useEffect(() => {
        if (focusId && !ids.includes(focusId)) setFocusId(undefined);
    }, [focusId, ids]);
    function requestSortFocus(id: string) {
        const focused = document.activeElement;
        if (
            !focused ||
            focused === document.body ||
            focused.getAttribute('data-node-sort-id') === id ||
            focused.closest('[role="menu"]')
        )
            setFocusId(id);
    }
    async function saveOrder(ordered: string[], focusedId: string) {
        const saved = await onReorder(ordered);
        requestSortFocus(focusedId);
        return saved;
    }
    const finish = async ({ active, over }: DragEndEvent) => {
        setActiveId(undefined);
        if (disabled || !over || active.id === over.id) return;
        const from = ids.indexOf(String(active.id));
        const to = ids.indexOf(String(over.id));
        if (from < 0 || to < 0) return;
        setAnnouncement(`已移动至第 ${to + 1} 位，正在保存`);
        const saved = await saveOrder(arrayMove(ids, from, to), String(active.id));
        setAnnouncement(saved ? `已移动至第 ${to + 1} 位，排序已保存` : '排序未保存，已恢复原顺序');
    };
    return (
        <div className="relative">
            <DndContext
                sensors={sensors}
                collisionDetection={closestCenter}
                onDragStart={({ active }) => setActiveId(String(active.id))}
                onDragEnd={finish}
                onDragCancel={({ active }) => {
                    setActiveId(undefined);
                    setAnnouncement('已取消排序');
                    requestSortFocus(String(active.id));
                }}
            >
                <SortableContext items={ids} strategy={rectSortingStrategy}>
                    <VirtualGrid
                        items={nodes}
                        getItemKey={nodeKey}
                        minItemWidth={240}
                        maxColumns={5}
                        gap={8}
                        estimateSize={270}
                        overscan={4}
                        className="mt-2"
                        scrollToKey={focusId}
                    >
                        {(node) => (
                            <SortableNode
                                key={node.id}
                                node={node}
                                ids={ids}
                                disabled={disabled || nodes.length < 2}
                                onReorder={(ordered) => saveOrder(ordered, node.id)}
                                focusRequested={focusId === node.id}
                                onFocusRestored={focusRestored}
                            >
                                {children}
                            </SortableNode>
                        )}
                    </VirtualGrid>
                </SortableContext>
                <DragOverlay dropAnimation={reducedMotion ? null : undefined}>
                    {activeNode ? (
                        <div
                            aria-hidden="true"
                            inert
                            className="pointer-events-none max-w-full rounded-lg shadow-xl"
                        >
                            {children(activeNode)}
                        </div>
                    ) : null}
                </DragOverlay>
                <span role="status" className="sr-only">
                    {announcement}
                </span>
            </DndContext>
        </div>
    );
}
export function SerialDebugModal({
    nodeId,
    path,
    title,
    onClose,
}: {
    nodeId: string;
    path: string;
    title: string;
    onClose: () => void;
}) {
    const debug = useSerialDebug(nodeId, path);
    const { message } = App.useApp();
    const [form] = Form.useForm<Edge.SerialSettings>();
    const values = Form.useWatch([], form) as Edge.SerialSettings | undefined;
    const [display, setDisplay] = useState<'hex' | 'text'>('hex');
    const [sendMode, setSendMode] = useState<'hex' | 'text'>('hex');
    const [input, setInput] = useState('');
    const [ending, setEnding] = useState('');
    const [follow, setFollow] = useState(true);
    const logRef = useRef<HTMLDivElement>(null);
    useEffect(() => {
        form.setFieldsValue(debug.settings);
    }, [form, debug.settings]);
    useEffect(() => {
        if (follow && debug.frames.length && logRef.current)
            logRef.current.scrollTop = logRef.current.scrollHeight;
    }, [debug.frames, follow]);
    const ready = debug.connection === 'ready';
    const changed =
        values &&
        Object.keys(debug.settings).some(
            (key) =>
                values[key as keyof Edge.SerialSettings] !==
                debug.settings[key as keyof Edge.SerialSettings]
        );
    const run = (operation: () => void) => {
        try {
            operation();
        } catch (error) {
            void message.error(error instanceof Error ? error.message : '操作失败');
        }
    };
    return (
        <FormModal
            open
            title={`串口调试 · ${title} · ${path}`}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            onCancel={onClose}
            styles={{
                container: { height: 'min(720px, 90dvh)' },
                body: { display: 'flex', flexDirection: 'column', gap: 12, overflow: 'hidden' },
            }}
            footer={
                <div className="flex flex-col gap-2 text-left">
                    <Space wrap>
                        <Select
                            aria-label="发送格式"
                            value={sendMode}
                            onChange={setSendMode}
                            options={[
                                { value: 'hex', label: 'HEX 发送' },
                                { value: 'text', label: '文本发送（UTF-8）' },
                            ]}
                        />
                        {sendMode === 'text' && (
                            <Select
                                aria-label="发送换行"
                                value={ending}
                                onChange={setEnding}
                                options={[
                                    { value: '', label: '无换行' },
                                    { value: '\r', label: 'CR' },
                                    { value: '\n', label: 'LF' },
                                    { value: '\r\n', label: 'CRLF' },
                                ]}
                            />
                        )}
                        <span className="text-xs text-slate-500">单次最多 1024 字节</span>
                    </Space>
                    <Input.TextArea
                        aria-label="发送内容"
                        value={input}
                        onChange={(event) => setInput(event.target.value)}
                        autoSize={{ minRows: 2, maxRows: 3 }}
                        maxLength={8192}
                        placeholder={
                            sendMode === 'hex' ? '01 03 00 00 00 02 C4 0B' : '输入要发送的文本'
                        }
                    />
                    <Flex justify="space-between" align="center" gap={8} wrap>
                        <span className="text-xs text-slate-500">
                            {debug.manual
                                ? changed
                                    ? '参数已修改，请先应用参数'
                                    : '自动采集已暂停，可以手动发送'
                                : '先暂停自动采集，再手动发送'}
                        </span>
                        <Space>
                            <Button onClick={onClose}>关闭</Button>
                            <Button
                                type="primary"
                                loading={debug.pending}
                                disabled={!ready || !debug.manual || !!changed || !input}
                                onClick={() =>
                                    run(() =>
                                        debug.send('write', {
                                            hex: serialPayloadHex(input, sendMode, ending),
                                        })
                                    )
                                }
                            >
                                发送
                            </Button>
                        </Space>
                    </Flex>
                </div>
            }
        >
            <Flex justify="space-between" align="center" gap={8} wrap>
                <Tag color={!ready ? 'default' : debug.manual ? 'orange' : 'green'}>
                    {debug.connection === 'connecting'
                        ? '正在连接'
                        : debug.connection === 'closed'
                          ? '已断开'
                          : debug.manual
                            ? '手动调试'
                            : '监听中'}
                </Tag>
                <Space wrap>
                    {debug.connection === 'closed' ? (
                        <Button onClick={debug.reconnect}>重新连接</Button>
                    ) : (
                        <Button
                            disabled={!ready}
                            loading={debug.pending}
                            onClick={() =>
                                run(() =>
                                    debug.manual
                                        ? debug.send('monitor')
                                        : debug.send('manual', debug.settings)
                                )
                            }
                        >
                            {debug.manual ? '恢复自动采集' : '暂停自动采集'}
                        </Button>
                    )}
                </Space>
            </Flex>
            {debug.notice && (
                <Alert
                    type={debug.connection === 'closed' ? 'warning' : 'info'}
                    showIcon
                    title={debug.notice}
                />
            )}
            <Form
                form={form}
                layout="vertical"
                initialValues={debug.settings}
                disabled={!ready || !debug.manual || debug.pending}
                className="shrink-0"
                onFinish={(raw) => {
                    const parsed = validateForm(form, serialSettingsSchema, raw);
                    if (parsed) run(() => debug.send('manual', parsed));
                }}
            >
                <div className="grid grid-cols-2 gap-x-3 sm:grid-cols-3">
                    <Form.Item label="波特率" name="baudRate" className="mb-2">
                        <Select
                            options={[
                                300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 57600, 115200,
                                230400, 460800,
                            ].map((value) => ({ value, label: String(value) }))}
                        />
                    </Form.Item>
                    <Form.Item label="数据位" name="dataBits" className="mb-2">
                        <Select
                            options={[5, 6, 7, 8].map((value) => ({ value, label: String(value) }))}
                        />
                    </Form.Item>
                    <Form.Item label="校验" name="parity" className="mb-2">
                        <Select
                            options={[
                                { value: 'none', label: '无 (N)' },
                                { value: 'even', label: '偶校验 (E)' },
                                { value: 'odd', label: '奇校验 (O)' },
                            ]}
                        />
                    </Form.Item>
                    <Form.Item label="停止位" name="stopBits" className="mb-2">
                        <Select
                            options={[
                                { value: 1, label: '1' },
                                { value: 2, label: '2' },
                            ]}
                        />
                    </Form.Item>
                    <Form.Item label="RS485" name="rs485" valuePropName="checked" className="mb-2">
                        <Switch />
                    </Form.Item>
                </div>
                {debug.manual && (
                    <Button
                        htmlType="submit"
                        size="small"
                        disabled={!changed}
                        loading={debug.pending}
                    >
                        应用串口参数
                    </Button>
                )}
            </Form>
            <Flex justify="space-between" align="center" gap={8} wrap className="shrink-0">
                <Space wrap>
                    <Select
                        aria-label="接收显示格式"
                        size="small"
                        value={display}
                        onChange={setDisplay}
                        options={[
                            { value: 'hex', label: 'HEX 显示' },
                            { value: 'text', label: '文本显示' },
                        ]}
                    />
                    <Switch
                        size="small"
                        checked={follow}
                        onChange={setFollow}
                        aria-label="自动滚动"
                    />
                    <span className="text-xs">自动滚动</span>
                    <Button size="small" onClick={debug.clear}>
                        清空记录
                    </Button>
                    <HelpTip title="保留最近 200 条记录。关闭调试或会话超时后，节点恢复自动采集。" />
                </Space>
                <span className="text-xs text-slate-500">
                    TX {debug.counts.tx} B · RX {debug.counts.rx} B
                    {debug.counts.dropped > 0 ? ` · 丢弃 ${debug.counts.dropped} B` : ''}
                </span>
            </Flex>
            <div
                ref={logRef}
                role="log"
                aria-label="串口收发记录"
                className="min-h-24 flex-1 overflow-auto rounded-md bg-slate-950 p-3 font-mono text-xs text-slate-100"
            >
                {debug.frames.length === 0 ? (
                    <span className="text-slate-400">等待串口数据…</span>
                ) : (
                    debug.frames.map((frame) => (
                        <div key={frame.id} className="mb-1 grid grid-cols-[auto_auto_1fr] gap-2">
                            <span className="text-slate-400">
                                {new Date(frame.timestamp).toLocaleTimeString('zh-CN', {
                                    hour12: false,
                                })}
                                .{String(frame.timestamp % 1000).padStart(3, '0')}
                            </span>
                            <span
                                className={
                                    frame.direction === 'TX' ? 'text-amber-300' : 'text-emerald-300'
                                }
                            >
                                {frame.direction}
                            </span>
                            <span className="whitespace-pre-wrap break-all">
                                {display === 'hex' ? frame.hex.match(/../g)?.join(' ') : frame.text}
                            </span>
                        </div>
                    ))
                )}
            </div>
        </FormModal>
    );
}

function TerminalModal({
    nodeId,
    open,
    onClose,
}: {
    nodeId?: string;
    open: boolean;
    onClose: () => void;
}) {
    const terminalHostRef = useRef<HTMLDivElement | null>(null);
    const [screen, setScreen] = useState<Edge.TerminalScreen | null>(null);
    const session = useTerminalSession(nodeId, screen);
    const { input, resize } = session;
    useEffect(() => {
        const host = terminalHostRef.current;
        if (!open || !nodeId || !host) return;
        let disposed = false;
        let fitFrame: number | undefined;
        const terminal = new Terminal({
            cursorBlink: true,
            fontFamily: "'Cascadia Mono', 'SFMono-Regular', Consolas, 'Liberation Mono', monospace",
            fontSize: 14,
            lineHeight: 1.2,
            scrollback: 2000,
            theme: {
                background: '#020617',
                foreground: '#d1fae5',
                cursor: '#6ee7b7',
                cursorAccent: '#020617',
                selectionBackground: '#164e63',
                black: '#0f172a',
                brightBlack: '#64748b',
                green: '#34d399',
                brightGreen: '#6ee7b7',
            },
        });
        const fitAddon = new FitAddon();
        terminal.loadAddon(fitAddon);
        terminal.open(host);
        try {
            const webgl = new WebglAddon();
            webgl.onContextLoss(() => webgl.dispose());
            terminal.loadAddon(webgl);
        } catch {
            // The default renderer remains available without WebGL.
        }
        const scheduleFit = () => {
            if (disposed || fitFrame !== undefined) return;
            fitFrame = window.requestAnimationFrame(() => {
                fitFrame = undefined;
                if (!host.clientWidth || !host.clientHeight) return;
                fitAddon.fit();
                resize(terminal.cols, terminal.rows);
            });
        };
        const resizeObserver = new ResizeObserver(scheduleFit);
        resizeObserver.observe(host);
        const focus = () => {
            if (disposed || document.visibilityState !== 'visible') return;
            scheduleFit();
            terminal.focus();
        };
        window.addEventListener('focus', focus);
        document.addEventListener('visibilitychange', focus);
        scheduleFit();
        const typed = terminal.onData(input);
        setScreen({
            size: () => ({ columns: terminal.cols, rows: terminal.rows }),
            reset: () => {
                terminal.reset();
                terminal.options.disableStdin = false;
            },
            write: (bytes, written) => {
                if (!disposed) terminal.write(bytes, written);
            },
            ready: () => {
                if (disposed) return;
                terminal.focus();
                scheduleFit();
            },
            closed: () => {
                if (!disposed) terminal.options.disableStdin = true;
            },
        });
        return () => {
            disposed = true;
            setScreen(null);
            if (fitFrame !== undefined) window.cancelAnimationFrame(fitFrame);
            resizeObserver.disconnect();
            window.removeEventListener('focus', focus);
            document.removeEventListener('visibilitychange', focus);
            typed.dispose();
            terminal.dispose();
        };
    }, [nodeId, open, input, resize]);
    return (
        <Modal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            onCancel={onClose}
            footer={null}
            width="min(960px, 94vw)"
            title={
                <Space>
                    <span>{`Web 终端 · ${session.state}`}</span>
                    {session.ended && (
                        <Button size="small" onClick={session.reconnect}>
                            重新连接
                        </Button>
                    )}
                </Space>
            }
            forceRender
            destroyOnHidden
            styles={{
                body: {
                    height: 'min(620px, calc(90dvh - 72px))',
                    padding: 0,
                    background: '#020617',
                },
            }}
            style={{ top: 'max(16px, 5dvh)', paddingBottom: 0 }}
        >
            <div
                className="h-full w-full overflow-hidden rounded-md bg-slate-950 p-3"
                role="application"
                aria-label="边缘节点终端"
            >
                <div ref={terminalHostRef} className="h-full min-h-0 w-full overflow-hidden" />
            </div>
        </Modal>
    );
}
function NodeIoTab({ scope, canControl }: { scope: Edge.EventScope; canControl: boolean }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { data, error, connectionError, isLoading, isFetching, refetch } = useEdgeIo(scope);
    const control = useIoControl(scope.nodeId ?? '');
    const [accepted, setAccepted] = useState<Record<string, string>>({});
    const columns: ColumnsType<Edge.IoChannel> = [
        {
            title: '通道',
            dataIndex: ['state', 'channel'],
            width: 100,
            render: (channel: string) => channel.toUpperCase(),
        },
        { title: '类型', dataIndex: ['state', 'kind'], width: 80 },
        {
            title: '状态',
            width: 130,
            render: (_, row) =>
                !row.state.available ? (
                    <Tag>不可用</Tag>
                ) : row.state.value === undefined ? (
                    '尚未上报'
                ) : row.state.kind === 'AI' ? (
                    `${row.state.value} mA`
                ) : (
                    <Tag color={row.state.value === '1' ? 'success' : 'default'}>
                        {row.state.kind === 'DO'
                            ? row.state.value === '1'
                                ? '开启'
                                : '关闭'
                            : row.state.value}
                    </Tag>
                ),
        },
        {
            title: '设备绑定',
            width: 190,
            render: (_, row) =>
                row.bindings.length ? (
                    row.bindings.map((binding) => binding.deviceName).join('、')
                ) : (
                    <span className="text-slate-500">未绑定</span>
                ),
        },
        {
            title: '控制',
            width: 150,
            render: (_, row) => {
                if (row.bindings.length) return <Tag>已绑定设备，只读</Tag>;
                if (row.state.kind !== 'DO') return '只读';
                const waiting = Boolean(
                    row.pending ||
                        (accepted[row.state.channel] &&
                            row.lastControl?.id !== accepted[row.state.channel])
                );
                const disabled =
                    !canControl ||
                    !data?.online ||
                    !data.current ||
                    !data.controlSupported ||
                    !row.state.available ||
                    !row.state.controllable ||
                    Boolean(connectionError || error) ||
                    isLoading ||
                    isFetching ||
                    control.isPending ||
                    waiting;
                return (
                    <Popconfirm
                        title={`确认${row.state.value === '1' ? '关闭' : '开启'} ${row.state.channel.toUpperCase()}？`}
                        disabled={disabled}
                        onConfirm={async () => {
                            const result = await control.mutateAsync({
                                channel: row.state.channel,
                                value: row.state.value !== '1',
                                idempotencyKey: createUuid(),
                            });
                            setAccepted((current) => ({
                                ...current,
                                [row.state.channel]: result.id,
                            }));
                        }}
                    >
                        <Button
                            size="small"
                            disabled={disabled}
                            loading={
                                (waiting && !row.lastControl?.uncertain) ||
                                (control.isPending &&
                                    control.variables?.channel === row.state.channel)
                            }
                        >
                            {row.lastControl?.uncertain
                                ? '结果待确认'
                                : row.state.value === '1'
                                  ? '关闭'
                                  : '开启'}
                        </Button>
                    </Popconfirm>
                );
            },
        },
        {
            title: '最近操作',
            width: 220,
            render: (_, row) =>
                row.lastControl ? (
                    <Tooltip title={row.lastControl.message}>
                        <Tag
                            color={
                                row.lastControl.uncertain
                                    ? 'warning'
                                    : row.lastControl.status === 'succeeded'
                                      ? 'success'
                                      : row.lastControl.status === 'failed'
                                        ? 'error'
                                        : 'processing'
                            }
                        >
                            {row.lastControl.uncertain
                                ? '结果待确认'
                                : row.lastControl.status === 'succeeded'
                                  ? '执行成功'
                                  : row.lastControl.status === 'failed'
                                    ? '执行失败'
                                    : '等待执行结果'}
                        </Tag>
                        {row.lastControl.message}
                    </Tooltip>
                ) : (
                    '—'
                ),
        },
    ];
    return (
        <Flex vertical gap={12}>
            <LiveQueryError error={error} retry={refetch} loading={isLoading} />
            {!data?.controlSupported && data && (
                <Alert
                    type="info"
                    showIcon
                    message="当前固件尚未提供节点 IO 实时状态与独立控制，请升级固件。"
                />
            )}
            {data && (!data.online || !data.current) && (
                <Alert
                    type="warning"
                    showIcon
                    message={
                        data.online
                            ? '等待当前会话的 IO 状态，暂不可控制。'
                            : '节点已离线，以下为最近状态。'
                    }
                />
            )}
            <Flex align="center" gap={6}>
                <span className="text-xs font-medium text-slate-600">IO 通道</span>
                <HelpTip title="已绑定设备的通道仅可查看，请在设备页面操作。ECM30 模拟量以 mA 显示。" />
            </Flex>
            <Table
                rowKey={(row) => row.state.channel}
                size="small"
                loading={isLoading}
                columns={columns}
                dataSource={data?.channels}
                pagination={false}
                sticky={detailTableSticky}
                scroll={{ x: 'max-content' }}
            />
        </Flex>
    );
}

export function EdgeNodePage() {
    const { has } = usePermissions();
    const canQuery = has('iot:edge:query');
    const canEdit = has('iot:edge:edit');
    const canConfig = has('iot:edge:config');
    const canFirmware = has('iot:edge:firmware');
    const canTerminal = has('iot:edge:terminal');
    const [searchText, setSearchText] = useState('');
    const scrollContainerRef = useRef<HTMLDivElement>(null);
    const detailContentRef = useRef<HTMLDivElement>(null);
    const detailTableSticky = useMemo(
        () => ({
            getContainer: () =>
                detailContentRef.current?.querySelector<HTMLElement>(
                    '.edge-node-detail-tab-scroll'
                ) ?? window,
        }),
        []
    );
    const [keyword, setKeyword] = useState('');
    const [status, setStatus] = useState<Edge.EnrollmentStatus>();
    const [selectedGroupId, setSelectedGroupId] = useState<string | null>(null);
    const [selectedId, setSelectedId] = useState<string>();
    const [detailDrawerSize, setDetailDrawerSize] = useState(
        'clamp(min(640px, 100vw), 960px, 100vw)'
    );
    const [detailTab, setDetailTab] = useState('networks');
    const [renamingNode, setRenamingNode] = useState<Edge.Node>();
    const [renameOpen, setRenameOpen] = useState(false);
    const [groupingNode, setGroupingNode] = useState<Edge.Node>();
    const [groupOpen, setGroupOpen] = useState(false);
    const [networkNode, setNetworkNode] = useState<Edge.Node>();
    const [networkManagerOpen, setNetworkManagerOpen] = useState(false);
    const [networkDraft, setNetworkDraft] = useState<NetworkDraftItem[]>([]);
    const [networkUplinkPreference, setNetworkUplinkPreference] =
        useState<Edge.NetworkUplinkPreference>();
    const [networkSwitchMode, setNetworkSwitchMode] = useState(false);
    const [networkRollbackTimeoutSec, setNetworkRollbackTimeoutSec] = useState(60);
    const [editingNetwork, setEditingNetwork] = useState<NetworkDraftItem>();
    const [firmwareNode, setFirmwareNode] = useState<Edge.Node>();
    const [terminalNode, setTerminalNode] = useState<Edge.Node>();
    const [serialDebug, setSerialDebug] = useState<{
        nodeId: string;
        path: string;
        title: string;
    }>();
    const [logLevel, setLogLevel] = useState<Edge.LogLevel>();
    const [nodeLogLevel, setNodeLogLevel] = useState<Edge.LogSetting>();
    const pendingLogLevelRef = useRef<{
        nodeId: string;
        previous?: Edge.LogSetting;
        target: Edge.LogSetting;
    } | null>(null);
    const [networkOpen, setNetworkOpen] = useState(false);
    const [firmwareOpen, setFirmwareOpen] = useState(false);
    const [firmwareUploadProgress, setFirmwareUploadProgress] =
        useState<Edge.FirmwareUploadProgress>();
    const [terminalOpen, setTerminalOpen] = useState(false);
    const [networkForm] = Form.useForm<Edge.NetworkConfig>();
    const [firmwareForm] = Form.useForm<Edge.FirmwareUpgradeDto>();
    const [nameForm] = Form.useForm<Edge.NameDto>();
    const [groupForm] = Form.useForm<Edge.GroupDto>();
    const networkMode = Form.useWatch('mode', networkForm);
    const networkBridge = Form.useWatch('bridge', networkForm);
    const firmwareFile = Form.useWatch('file', firmwareForm);
    const supportsDhcpServer = (networkNode?.capability.networkConfigVersion ?? 0) >= 4;
    const managedNetwork =
        (networkNode?.capability.networkConfigVersion ?? 0) >= 5
            ? networkNode?.capability.managedNetwork
            : undefined;
    const reportedUplinkPreference = managedNetwork?.uplinkPreference;
    const pendingUplinkPreference =
        reportedUplinkPreference && networkUplinkPreference !== reportedUplinkPreference
            ? networkUplinkPreference
            : undefined;
    const switchPorts = managedNetwork?.switchPorts;
    const pendingSwitchMode = networkSwitchMode && Boolean(switchPorts?.length);
    const hasManualNetworkChanges = networkDraft.some((item) => item.dirty);
    const hasManagedNetworkChanges = Boolean(pendingUplinkPreference) || pendingSwitchMode;
    const hasNetworkChanges = hasManualNetworkChanges || hasManagedNetworkChanges;
    const { message, modal } = App.useApp();
    const eventScope: Edge.EventScope = {
        dtu: Boolean(selectedId && detailTab === 'dtu'),
        io: Boolean(selectedId && detailTab === 'io'),
        nodeId: selectedId,
        logs: selectedId && detailTab === 'events' ? { limit: 48, level: logLevel } : undefined,
        vpn: Boolean(selectedId && detailTab === 'vpn' && has('iot:vpn:query')),
    };
    const {
        data,
        isLoading,
        isFetching,
        refetch,
        error: inventoryError,
        connectionError: inventoryConnectionError,
    } = useEdgeInventory(canQuery, eventScope);
    const { data: edgeGroups = EMPTY_GROUPS, isLoading: groupsLoading } = useEdgeGroupTree();
    const groupSave = useEdgeGroupSave();
    const groupDelete = useEdgeGroupDelete();
    const orderOwner = useAuthStore((state) => state.user?.id);
    const [cardOrder, setCardOrder] = useState<{ owner?: string; ids: string[] }>();
    const [orderPending, setOrderPending] = useState(false);
    const orderLock = useRef(false);
    const serverNodes = useMemo(() => sortEdgeNodes(data ?? EMPTY_NODES), [data]);
    const orderedNodes = useMemo(
        () =>
            sortEdgeNodes(
                serverNodes,
                cardOrder && cardOrder.owner === orderOwner ? cardOrder.ids : []
            ),
        [serverNodes, cardOrder, orderOwner]
    );
    useEffect(() => {
        if (!cardOrder || orderPending) return;
        const expected = new Set(cardOrder.ids);
        const received = serverNodes.filter((node) => expected.has(node.id)).map((node) => node.id);
        const present = new Set(received);
        const wanted = cardOrder.ids.filter((id) => present.has(id));
        if (cardOrder.owner !== orderOwner || wanted.every((id, index) => received[index] === id))
            setCardOrder(undefined);
    }, [cardOrder, orderOwner, orderPending, serverNodes]);
    async function handleReorderNodes(items: Edge.Node[], ids: string[]) {
        if (!canEdit || keyword.trim() || searchText.trim() || status || orderLock.current)
            return false;
        const sectionIds = new Set(items.map((node) => node.id));
        if (ids.length !== items.length || ids.some((id) => !sectionIds.has(id))) return false;
        const owner = orderOwner;
        const previous = cardOrder;
        orderLock.current = true;
        setOrderPending(true);
        try {
            await persistEdgeNodeOrder(
                orderedNodes.map((node) => node.id),
                ids,
                (next) => {
                    if (useAuthStore.getState().user?.id === owner)
                        setCardOrder({ owner, ids: next });
                }
            );
            if (useAuthStore.getState().user?.id === owner) message.success('节点顺序已保存');
            return true;
        } catch (error) {
            if (useAuthStore.getState().user?.id === owner) {
                setCardOrder(previous);
                message.error(
                    `排序保存失败，已恢复原顺序：${error instanceof Error ? error.message : String(error)}`
                );
            }
            return false;
        } finally {
            orderLock.current = false;
            setOrderPending(false);
        }
    }
    const groupView = useMemo(
        () => buildEdgeNodeGroupView(edgeGroups, orderedNodes, selectedGroupId, keyword, status),
        [edgeGroups, orderedNodes, selectedGroupId, keyword, status]
    );
    const nodeCountByGroup = useMemo(() => {
        const counts = new Map<string, number>();
        for (const node of data ?? EMPTY_NODES)
            counts.set(node.groupId, (counts.get(node.groupId) ?? 0) + 1);
        return counts;
    }, [data]);
    const groupTitle = useCallback(
        (group: Edge.GroupTreeItem) =>
            `${group.name} (${nodeCountByGroup.get(group.id) ?? 0})${group.status === 'disabled' ? ' · 已停用' : ''}`,
        [nodeCountByGroup]
    );
    const operatorName = useMobileOperatorName();
    const fetchConfiguration = useFetchEdgeConfiguration();
    const nodes = groupView.filtered;
    const scrollScope = `${selectedGroupId ?? 'all'}:${keyword}:${status ?? 'all'}`;
    useEffect(() => {
        void scrollScope;
        if (scrollContainerRef.current) scrollContainerRef.current.scrollTop = 0;
    }, [scrollScope]);
    const edgeGroupOptions = useMemo(() => groupSelectOptions(edgeGroups), [edgeGroups]);
    const {
        data: detail,
        isLoading: detailLoading,
        error: detailError,
        connectionError: detailConnectionError,
        refetch: retryDetail,
    } = useEdgeDetail(eventScope);
    const {
        data: eventLogs,
        isFetching: eventLogsLoading,
        refetch: refreshEventLogs,
        error: eventLogsError,
        connectionError: eventLogsConnectionError,
    } = useEdgeLogs(
        eventScope,
        Boolean(
            selectedId && detailTab === 'events' && detail?.status.online && detail.capability.logs
        )
    );
    const enrollment = useEnrollmentMutation();
    const edgeDelete = useEdgeDeleteMutation();
    const nodeName = useRenameEdgeNode();
    const nodeGroup = useAssignEdgeNodeGroup();
    const network = useConfigureEdgeNetwork();
    const deviceConfigSync = useDeviceConfigSyncMutation();
    const firmwareUpgrade = useFirmwareUpgradeMutation();
    const logLevelControl = useSetEdgeLogLevel();
    useEffect(() => {
        if (!selectedId) return;
        const exists = data?.some((node) => node.id === selectedId) ?? true;
        if (!exists) setSelectedId(undefined);
    }, [data, selectedId]);
    const detailId = detail?.id;
    const serverLogLevel = detail?.status.log?.level;
    useEffect(() => {
        if (!detailId) {
            pendingLogLevelRef.current = null;
            return;
        }
        const pending = pendingLogLevelRef.current;
        if (pending && pending.nodeId === detailId) {
            if (serverLogLevel === pending.previous) return;
            pendingLogLevelRef.current = null;
        }
        setNodeLogLevel(serverLogLevel);
    }, [detailId, serverLogLevel]);
    const showDetail = useCallback((node: Edge.Node) => {
        setDetailTab('networks');
        setLogLevel(undefined);
        pendingLogLevelRef.current = null;
        setSelectedId(node.id);
    }, []);
    if (!canQuery) {
        return (
            <PageContainer>
                <Result status="403" title="无权限" subTitle="您没有查询边缘节点的权限" />
            </PageContainer>
        );
    }
    const approveEnrollment = (node: Edge.Node) => {
        modal.confirm({
            zIndex: EDGE_ACTION_MODAL_Z_INDEX,
            title: `批准 IMEI ${node.imei} 注册？`,
            content: '批准后当前连接会立即转为已批准会话，节点将上报能力并自动同步当前设备配置。',
            onOk: () =>
                enrollment.mutateAsync({
                    id: node.id,
                    status: 'approved',
                    name: node.name || node.hostname,
                }),
        });
    };
    const deleteEnrollment = (node: Edge.Node) => {
        modal.confirm({
            zIndex: EDGE_ACTION_MODAL_Z_INDEX,
            title: `删除 IMEI ${node.imei} 的注册申请？`,
            content: '删除后当前连接会断开；节点再次连接时会重新进入待处理状态。',
            okButtonProps: { danger: true },
            okText: '删除',
            onOk: () =>
                edgeDelete.mutateAsync(node.id).then(() => {
                    if (selectedId === node.id) setSelectedId(undefined);
                }),
        });
    };
    const showNetworkManager = async (node: Edge.Node) => {
        const current = node.networks && node.interfaces ? node : await fetchConfiguration(node.id);
        setNetworkDraft(
            (current.networks ?? []).map((item) =>
                networkDraftFromReported(item, current.interfaces ?? [])
            )
        );
        setNetworkUplinkPreference(undefined);
        setNetworkSwitchMode(false);
        setNetworkRollbackTimeoutSec(60);
        setEditingNetwork(undefined);
        setNetworkOpen(false);
        setNetworkNode(current);
        setNetworkManagerOpen(true);
    };
    const showNetworkEditor = (item?: NetworkDraftItem) => {
        const interfaces = networkNode?.interfaces ?? [];
        const occupiedDevices = new Set(
            networkDraft
                .filter((entry) => entry.operation === 'upsert')
                .flatMap((entry) =>
                    entry.bridge ? entry.bridgePorts : entry.device ? [entry.device] : []
                )
        );
        const firstDevice = physicalNetworkInterfaces(interfaces).find(
            (iface) => !occupiedDevices.has(iface.name)
        )?.name;
        networkForm.resetFields();
        networkForm.setFieldsValue(
            item
                ? {
                      operation: 'upsert',
                      name: item.name,
                      mode: item.mode,
                      device: item.device,
                      bridge: item.bridge,
                      bridgePorts: item.bridgePorts,
                      ip: item.ip,
                      prefixLength: item.prefixLength,
                      gateway: item.gateway,
                      dhcpServer: item.dhcpServer,
                  }
                : {
                      operation: 'upsert',
                      name: '',
                      mode: 'dhcp',
                      device: firstDevice,
                      bridge: false,
                      bridgePorts: [],
                      ip: '',
                      prefixLength: 0,
                      gateway: '',
                  }
        );
        setEditingNetwork(item);
        setNetworkOpen(true);
    };
    const submitNetworkDraft = () => {
        if (!networkNode) return;
        if (hasManualNetworkChanges) {
            const activeNames = new Set<string>();
            const activeDevices = new Set<string>();
            const pendingDeleteNames = new Set<string>(
                networkDraft
                    .filter((item) => item.operation === 'delete')
                    .map((item) => item.sourceName ?? item.name)
            );
            for (const item of networkDraft) {
                if (item.operation !== 'upsert') continue;
                if (activeNames.has(item.name) || pendingDeleteNames.has(item.name)) {
                    void message.error(`逻辑接口名称「${item.name}」与现有或待删除接口冲突`);
                    return;
                }
                activeNames.add(item.name);
                const ports = item.bridge
                    ? (item.bridgePorts ?? [])
                    : item.device
                      ? [item.device]
                      : [];
                for (const port of ports) {
                    if (activeDevices.has(port)) {
                        void message.error(`物理网卡「${port}」被多个接口重复占用`);
                        return;
                    }
                    activeDevices.add(port);
                }
            }
        }
        const parsed = networkSchema.safeParse({
            interfaces: networkDraft
                .filter((item) => item.dirty)
                .map(({ original, dirty, up, sourceName, dhcpServer, ...item }) => {
                    if (item.operation === 'delete') {
                        return { ...item, name: sourceName ?? item.name };
                    }
                    const dhcpServerChanged =
                        supportsDhcpServer &&
                        dhcpServer !== undefined &&
                        dhcpServer !==
                            networkNode.networks?.find((network) => network.name === sourceName)
                                ?.dhcpServer;
                    const config = dhcpServerChanged ? { ...item, dhcpServer } : item;
                    return sourceName && sourceName !== item.name
                        ? { ...config, previousName: sourceName }
                        : config;
                }),
            rollbackTimeoutSec: networkRollbackTimeoutSec,
            ...(pendingUplinkPreference ? { uplinkPreference: pendingUplinkPreference } : {}),
            ...(pendingSwitchMode ? { switchMode: true } : {}),
        });
        if (!parsed.success) {
            void message.error(parsed.error.issues[0]?.message ?? '网络配置校验失败');
            return;
        }
        if (parsed.data.switchMode && switchPorts?.length) {
            modal.confirm({
                zIndex: EDGE_ACTION_MODAL_Z_INDEX + 1,
                title: '确认下发交换机模式预设？',
                content: (
                    <>
                        <SwitchModePreview ports={switchPorts} />
                        <p>
                            设备可能暂时失联。若 br-lan 未取得新的 DHCP IPv4
                            地址，或下发此预设的平台未在 {parsed.data.rollbackTimeoutSec}{' '}
                            秒内确认，节点会自动还原原配置。
                        </p>
                        {parsed.data.uplinkPreference && <p>待修改的上行优先级也将一同下发。</p>}
                    </>
                ),
                okText: '确认下发',
                cancelText: '返回检查',
                okButtonProps: { danger: true },
                focusable: { autoFocusButton: 'cancel' },
                onOk: () =>
                    network
                        .mutateAsync({ id: networkNode.id, data: parsed.data })
                        .then(() => setNetworkManagerOpen(false)),
            });
            return;
        }
        network.mutate(
            { id: networkNode.id, data: parsed.data },
            {
                onSuccess: () => {
                    setNetworkManagerOpen(false);
                },
            }
        );
    };
    const showRename = (node: Edge.Node) => {
        nameForm.setFieldsValue({ name: node.name || node.hostname });
        setRenamingNode(node);
        setRenameOpen(true);
    };
    const showGroup = (node: Edge.Node) => {
        groupForm.setFieldsValue({ groupId: node.groupId || '' });
        setGroupingNode(node);
        setGroupOpen(true);
    };
    const showFirmware = (node: Edge.Node) => {
        firmwareUpgrade.reset();
        setFirmwareUploadProgress(undefined);
        firmwareForm.resetFields();
        firmwareForm.setFieldsValue({ keepSettings: true });
        setFirmwareNode(node);
        setFirmwareOpen(true);
    };
    const interfaceColumns: ColumnsType<Edge.NetworkInterface> = [
        { title: '接口', dataIndex: 'name' },
        { title: 'MAC', dataIndex: 'mac', render: (value) => value || '-' },
        {
            title: 'IPv4',
            render: (_, item) => (item.ipv4 ? `${item.ipv4}/${item.prefixLength}` : '-'),
        },
        {
            title: '状态',
            dataIndex: 'up',
            render: (value) => (
                <Tag color={value ? 'success' : 'default'}>{value ? 'UP' : 'DOWN'}</Tag>
            ),
        },
        {
            title: '类型',
            render: (_, item) => (item.bridge ? `网桥 ${item.bridgePorts.join(', ')}` : '网口'),
        },
    ];
    const networkInfoColumns: ColumnsType<Edge.Network> = [
        { title: '逻辑接口', dataIndex: 'name', width: 120 },
        {
            title: '地址方式',
            dataIndex: 'mode',
            width: 100,
            render: (value: Edge.Network['mode']) =>
                value === 'dhcp' ? 'DHCP' : value === 'static' ? '静态 IPv4' : '-',
        },
        {
            title: '网卡 / 网桥成员',
            render: (_, item) => {
                const binding = normalizeReportedNetwork(item, detail?.interfaces ?? []);
                return binding.bridge
                    ? binding.bridgePorts.join(', ') || '-'
                    : binding.device || '-';
            },
        },
        {
            title: 'IPv4',
            render: (_, item) => (item.ipv4 ? `${item.ipv4}/${item.prefixLength}` : '-'),
        },
        ...((detail?.capability.networkConfigVersion ?? 0) >= 4 ? [dhcpServerColumn] : []),
        {
            title: '状态',
            dataIndex: 'up',
            width: 80,
            render: (value) => (
                <Tag color={value ? 'success' : 'default'}>{value ? 'UP' : 'DOWN'}</Tag>
            ),
        },
    ];
    const networkDraftColumns: ColumnsType<NetworkDraftItem> = [
        {
            title: '逻辑接口',
            dataIndex: 'name',
            width: 160,
            render: (name: string, item) =>
                item.sourceName && item.sourceName !== name ? `${item.sourceName} → ${name}` : name,
        },
        {
            title: '地址方式',
            dataIndex: 'mode',
            width: 100,
            render: (value: NetworkDraftItem['mode'], item) =>
                item.operation === 'delete'
                    ? '-'
                    : value === 'dhcp'
                      ? 'DHCP'
                      : value === 'static'
                        ? '静态 IPv4'
                        : '-',
        },
        {
            title: '网卡 / 网桥成员',
            render: (_, item) =>
                item.bridge ? item.bridgePorts?.join(', ') || '-' : item.device || '-',
        },
        {
            title: 'IPv4',
            render: (_, item) =>
                item.operation !== 'delete' && item.ip ? `${item.ip}/${item.prefixLength}` : '-',
        },
        ...(supportsDhcpServer
            ? [
                  {
                      ...dhcpServerColumn,
                      render: (value: boolean | undefined, item: NetworkDraftItem) =>
                          item.operation === 'delete'
                              ? '-'
                              : !item.original && value === undefined
                                ? '未设置'
                                : dhcpServerColumn.render(value),
                  },
              ]
            : []),
        {
            title: '修改状态',
            width: 100,
            render: (_, item) => {
                if (item.operation === 'delete') return <Tag color="error">待删除</Tag>;
                if (!item.original) return <Tag color="success">待新增</Tag>;
                if (item.dirty) return <Tag color="processing">待更新</Tag>;
                return <Tag>未修改</Tag>;
            },
        },
        {
            title: '操作',
            width: 140,
            render: (_, item) => (
                <Space size={4}>
                    {item.operation === 'delete' ? (
                        <Button
                            type="link"
                            size="small"
                            onClick={() => {
                                const sourceName = item.sourceName ?? item.name;
                                const original = networkNode?.networks?.find(
                                    (candidate) => candidate.name === sourceName
                                );
                                if (!original) return;
                                setNetworkDraft((current) =>
                                    current.map((candidate) =>
                                        (candidate.sourceName ?? candidate.name) === sourceName
                                            ? networkDraftFromReported(
                                                  original,
                                                  networkNode?.interfaces ?? []
                                              )
                                            : candidate
                                    )
                                );
                            }}
                        >
                            恢复
                        </Button>
                    ) : (
                        <>
                            <Button
                                type="link"
                                size="small"
                                disabled={hasManagedNetworkChanges}
                                onClick={() => showNetworkEditor(item)}
                            >
                                编辑
                            </Button>
                            <Popconfirm
                                disabled={hasManagedNetworkChanges}
                                title={`将逻辑接口 ${item.name} 标记为待删除？`}
                                description="这里只修改草稿，点击“保存并下发全部配置”后节点才会应用。"
                                onConfirm={() =>
                                    setNetworkDraft((current) =>
                                        item.original
                                            ? current.map((candidate) =>
                                                  (candidate.sourceName ?? candidate.name) ===
                                                  (item.sourceName ?? item.name)
                                                      ? {
                                                            ...candidate,
                                                            operation: 'delete',
                                                            dirty: true,
                                                        }
                                                      : candidate
                                              )
                                            : current.filter(
                                                  (candidate) =>
                                                      (candidate.sourceName ?? candidate.name) !==
                                                      item.name
                                              )
                                    )
                                }
                            >
                                <Button
                                    type="link"
                                    size="small"
                                    danger
                                    disabled={hasManagedNetworkChanges}
                                >
                                    删除
                                </Button>
                            </Popconfirm>
                        </>
                    )}
                </Space>
            ),
        },
    ];
    const assignedNetworkDevices = new Set(
        networkDraft
            .filter(
                (item) =>
                    item.operation === 'upsert' &&
                    (item.sourceName ?? item.name) !==
                        (editingNetwork?.sourceName ?? editingNetwork?.name)
            )
            .flatMap((item) => (item.bridge ? item.bridgePorts : item.device ? [item.device] : []))
    );
    const networkInterfaces = networkNode?.interfaces ?? [];
    const networkDeviceOptions = physicalNetworkInterfaces(networkInterfaces).map((item) => ({
        value: item.name,
        label: item.displayName ? `${item.displayName} (${item.name})` : item.name,
        disabled: assignedNetworkDevices.has(item.name),
    }));
    const serialColumns: ColumnsType<Edge.SerialPort> = [
        { title: '串口', dataIndex: 'path' },
        { title: '名称', dataIndex: 'displayName' },
        { title: '可读写', dataIndex: 'available', render: (value) => (value ? '是' : '否') },
        { title: 'RS485', dataIndex: 'rs485', render: (value) => (value ? '是' : '未确认') },
        {
            title: '操作',
            width: 100,
            render: (_, port) =>
                canTerminal && (
                    <Tooltip
                        title={
                            !detail?.capability.serialDebug
                                ? '需要支持串口调试的新版固件'
                                : !detail.status.online
                                  ? '节点离线'
                                  : !port.available
                                    ? '串口不可用'
                                    : undefined
                        }
                    >
                        <Button
                            type="link"
                            size="small"
                            disabled={
                                !detail?.capability.serialDebug ||
                                !detail.status.online ||
                                !port.available
                            }
                            onClick={() =>
                                detail &&
                                setSerialDebug({
                                    nodeId: detail.id,
                                    path: port.path,
                                    title: detail.name || detail.imei,
                                })
                            }
                        >
                            串口调试
                        </Button>
                    </Tooltip>
                ),
        },
    ];
    const taskColumns: ColumnsType<Edge.Task> = [
        { title: '类型', dataIndex: 'taskType' },
        { title: '状态', dataIndex: 'status', render: statusTag },
        {
            title: '进度',
            width: 220,
            render: (_, item) =>
                item.taskType === 'firmware' ? (
                    <Progress
                        percent={item.progressPercent}
                        size="small"
                        status={
                            item.status === 'failed'
                                ? 'exception'
                                : item.status === 'succeeded'
                                  ? 'success'
                                  : 'active'
                        }
                        format={(percent) =>
                            `${percent ?? 0}% · ${formatBytes(item.downloadedBytes)} / ${formatBytes(item.totalBytes)}`
                        }
                    />
                ) : (
                    '-'
                ),
        },
        { title: '结果', dataIndex: 'message', render: (value) => value || '-' },
        {
            title: '创建时间',
            dataIndex: 'createdAt',
            render: (value) => formatDateTime(value),
        },
    ];
    const logColumns: ColumnsType<Edge.LogLine> = [
        {
            title: '时间',
            dataIndex: 'time',
            width: 170,
            render: (value) => formatDateTime(value),
        },
        {
            title: '级别',
            dataIndex: 'level',
            width: 90,
            render: logLevelTag,
        },
        { title: '来源', dataIndex: 'source', width: 110, render: (value) => value || '-' },
        { title: '事件', dataIndex: 'message', width: 180, render: (value) => value || '-' },
        { title: '详情', dataIndex: 'detail', render: (value) => value || '-' },
    ];
    const renderNodeCards = (items: Edge.Node[]) => (
        <EdgeNodeGrid
            nodes={items}
            disabled={
                !canEdit || Boolean(keyword.trim() || searchText.trim() || status) || orderPending
            }
            onReorder={(ids) => handleReorderNodes(items, ids)}
        >
            {(node, dragHandle) => (
                <EdgeNodeCard
                    key={node.id}
                    node={node}
                    dragHandle={dragHandle}
                    operatorName={operatorName}
                    onOpen={showDetail}
                />
            )}
        </EdgeNodeGrid>
    );
    const renderSectionStats = (
        items: Edge.Node[],
        aggregate?: {
            total: number;
            online: number;
            offline: number;
        }
    ) => {
        const stats = aggregate ?? {
            total: items.length,
            online: items.filter((node) => node.status.online).length,
            offline: items.filter((node) => !node.status.online).length,
        };
        return (
            <Space size={6} wrap>
                <Tag color="blue">{stats.total} 个</Tag>
                {stats.online > 0 && <Tag color="green">{stats.online} 在线</Tag>}
                {stats.offline > 0 && <Tag color="red">{stats.offline} 离线</Tag>}
            </Space>
        );
    };
    const renderGroupSection = (group: Edge.GroupTreeItem, depth = 0): ReactNode => {
        const stats = groupView.stats.get(group.id);
        if (!stats?.total) return null;
        const direct = groupView.direct.get(group.id) ?? [];
        const children = (group.children ?? []).filter(
            (child) => (groupView.stats.get(child.id)?.total ?? 0) > 0
        );
        return (
            <section
                key={group.id}
                className="rounded-xl border border-slate-200 bg-slate-50/70 p-2.5 [margin-left:var(--group-depth-offset)]"
                style={
                    {
                        '--group-depth-offset': depth > 0 ? `${depth * 12}px` : '0px',
                    } as CSSProperties
                }
            >
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="text-sm font-semibold text-slate-800">{group.name}</div>
                    {renderSectionStats(direct, stats)}
                </Flex>
                {direct.length > 0 && renderNodeCards(direct)}
                {children.length > 0 && (
                    <Space direction="vertical" className="mt-2.5 w-full" size="small">
                        {children.map((child) => renderGroupSection(child, depth + 1))}
                    </Space>
                )}
            </section>
        );
    };
    const renderUngroupedSection = (items: Edge.Node[]) =>
        items.length > 0 && (
            <section className="rounded-xl border border-slate-200 bg-slate-50/70 p-2.5">
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="flex min-w-0 items-center gap-1.5">
                        <div className="text-sm font-semibold text-slate-800">未分组</div>
                        <HelpTip title="没有绑定节点分组的卡片会统一在这里展示" />
                    </div>
                    {renderSectionStats(items)}
                </Flex>
                {renderNodeCards(items)}
            </section>
        );
    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <h3 className="m-0 text-base font-medium">边缘节点</h3>
                    <Space wrap>
                        <Button
                            icon={<DownloadOutlined />}
                            href={windowsClientDownloadUrl}
                            download
                        >
                            下载 Windows 客户端
                        </Button>
                        <GroupTreePanel
                            groups={edgeGroups}
                            loading={groupsLoading}
                            selectedGroupId={selectedGroupId}
                            onSelect={setSelectedGroupId}
                            allLabel="全部节点"
                            ungroupedCount={groupView.ungroupedCount}
                            groupTitle={groupTitle}
                            canManage={canEdit}
                            formNoun="边缘节点分组"
                            remarkMaxLength={500}
                            deleteHint="请先移出该分组的子分组和边缘节点。"
                            saving={groupSave.isPending}
                            toFormValues={toGroupFormValues}
                            onSave={(values, onSaved) =>
                                groupSave.mutate(values, { onSuccess: onSaved })
                            }
                            onDelete={(group) => groupDelete.mutateAsync(group.id)}
                        />
                        <Input.Search
                            allowClear
                            className="w-[240px]"
                            placeholder="IMEI / 名称 / 型号"
                            enterButton
                            value={searchText}
                            onChange={(event) => {
                                setSearchText(event.target.value);
                                if (!event.target.value) setKeyword('');
                            }}
                            onSearch={(value) => setKeyword(value.trim())}
                        />
                        <Select
                            allowClear
                            className="w-[130px]"
                            placeholder="注册状态"
                            value={status}
                            onChange={setStatus}
                            options={[
                                { value: 'pending', label: '待处理' },
                                { value: 'approved', label: '已批准' },
                            ]}
                        />
                        <Tooltip title="刷新">
                            <Button
                                icon={<ReloadOutlined />}
                                loading={isFetching}
                                onClick={() => void refetch()}
                            />
                        </Tooltip>
                    </Space>
                </div>
            }
        >
            <LiveQueryError
                error={
                    inventoryError ??
                    detailError ??
                    (detailTab === 'events' ? eventLogsError : null) ??
                    inventoryConnectionError ??
                    detailConnectionError ??
                    (detailTab === 'events' ? eventLogsConnectionError : null)
                }
                retry={
                    inventoryError || inventoryConnectionError
                        ? refetch
                        : detailError || detailConnectionError
                          ? retryDetail
                          : refreshEventLogs
                }
                loading={isFetching}
            />
            <div
                ref={scrollContainerRef}
                className="min-h-0 flex-1 overflow-y-auto overflow-x-hidden"
            >
                {isLoading && nodes.length === 0 ? (
                    <div className={EDGE_CARD_GRID_CLASS}>
                        {['first', 'second', 'third', 'fourth'].map((key) => (
                            <div key={key} className="rounded-lg bg-white px-3.5 py-3">
                                <Skeleton active paragraph={{ rows: 4 }} />
                            </div>
                        ))}
                    </div>
                ) : nodes.length === 0 ? (
                    <div className="py-16">
                        <Empty description={keyword ? '未找到匹配的边缘节点' : '暂无边缘节点'} />
                    </div>
                ) : (
                    <Space direction="vertical" className="w-full" size="small">
                        {groupView.roots.length > 0 ? (
                            <>
                                {groupView.roots.map((group) => renderGroupSection(group))}
                                {selectedGroupId === null &&
                                    renderUngroupedSection(groupView.ungrouped)}
                            </>
                        ) : selectedGroupId === 'ungrouped' ? (
                            renderUngroupedSection(nodes)
                        ) : (
                            <section className="rounded-xl border border-slate-200 bg-slate-50/70 p-2.5">
                                <Flex justify="space-between" align="center" gap={8} wrap>
                                    <div className="text-sm font-semibold text-slate-800">
                                        全部节点
                                    </div>
                                    {renderSectionStats(nodes)}
                                </Flex>
                                {renderNodeCards(nodes)}
                            </section>
                        )}
                    </Space>
                )}
            </div>

            <Drawer
                open={Boolean(selectedId)}
                zIndex={EDGE_DETAIL_DRAWER_Z_INDEX}
                onClose={() => setSelectedId(undefined)}
                title={
                    detail
                        ? `${detail.name || detail.hostname || '边缘节点'} · ${detail.imei}`
                        : '边缘节点详情'
                }
                extra={
                    detail ? (
                        <Space wrap>
                            {canEdit && (
                                <>
                                    <Button
                                        icon={<EditOutlined />}
                                        onClick={() => showRename(detail)}
                                    >
                                        修改名称
                                    </Button>
                                    <Button
                                        icon={<ApartmentOutlined />}
                                        onClick={() => showGroup(detail)}
                                    >
                                        设置分组
                                    </Button>
                                </>
                            )}
                            {detail.enrollmentStatus === 'approved' &&
                                canTerminal &&
                                detail.capability.terminal && (
                                    <Tooltip
                                        title={detail.status.online ? '打开 Web 终端' : '节点离线'}
                                    >
                                        <span>
                                            <Button
                                                icon={<CodeOutlined />}
                                                disabled={!detail.status.online}
                                                onClick={() => {
                                                    setTerminalNode(detail);
                                                    setTerminalOpen(true);
                                                }}
                                            >
                                                Web 终端
                                            </Button>
                                        </span>
                                    </Tooltip>
                                )}
                        </Space>
                    ) : null
                }
                footer={
                    detail?.enrollmentStatus === 'pending' && canEdit ? (
                        <Flex justify="end" gap={8}>
                            <Button
                                danger
                                icon={<DeleteOutlined />}
                                loading={edgeDelete.isPending && edgeDelete.variables === detail.id}
                                onClick={() => deleteEnrollment(detail)}
                            >
                                删除注册申请
                            </Button>
                            <Button
                                type="primary"
                                icon={<CheckOutlined />}
                                loading={
                                    enrollment.isPending && enrollment.variables?.id === detail.id
                                }
                                onClick={() => approveEnrollment(detail)}
                            >
                                批准注册
                            </Button>
                        </Flex>
                    ) : undefined
                }
                size={detailDrawerSize}
                resizable={{
                    onResize: (size) => {
                        const percent = Math.min(
                            100,
                            Math.max(0, (size / window.innerWidth) * 100)
                        );
                        setDetailDrawerSize(`clamp(min(640px, 100vw), ${percent}vw, 100vw)`);
                    },
                }}
                loading={detailLoading}
                classNames={{ body: 'edge-node-detail-body' }}
                styles={{
                    body: {
                        display: 'flex',
                        flexDirection: 'column',
                        minHeight: 0,
                        minWidth: 0,
                        overflow: 'clip',
                    },
                }}
            >
                <LiveQueryError
                    error={detailError ?? detailConnectionError ?? inventoryConnectionError}
                    retry={detailError || detailConnectionError ? retryDetail : refetch}
                    loading={detailLoading}
                />
                {detail && (
                    <EdgeDetailTableStickyContext value={detailTableSticky}>
                        <div
                            ref={detailContentRef}
                            className="flex min-h-0 min-w-0 flex-1 flex-col"
                        >
                            <div className="max-h-[34vh] shrink-0 overflow-y-auto">
                                <Descriptions
                                    bordered
                                    size="small"
                                    column={{ xs: 1, sm: 2, lg: 3 }}
                                    styles={{
                                        label: { padding: '4px 6px', fontSize: 12 },
                                        content: {
                                            padding: '4px 6px',
                                            fontSize: 12,
                                            overflowWrap: 'anywhere',
                                        },
                                    }}
                                >
                                    <Descriptions.Item label="IMEI">
                                        {detail.imei}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="ICCID">
                                        <span className="break-all font-mono">
                                            {detail.mobile.iccid || '-'}
                                        </span>
                                    </Descriptions.Item>
                                    <Descriptions.Item label="状态">
                                        {statusTag(detail.enrollmentStatus)}{' '}
                                        {detail.status.online ? (
                                            <Tag color="success">在线</Tag>
                                        ) : (
                                            <Tag>离线</Tag>
                                        )}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="型号">
                                        {detail.model || '-'}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="软件版本">
                                        {detail.softwareVersion || '-'}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="架构">
                                        {detail.architecture || '-'}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="OpenWrt">
                                        {detail.openwrtRelease || '-'}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="待上报队列">
                                        {detail.status.outbox.records} 条 /{' '}
                                        {formatBytes(detail.status.outbox.bytes)}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="今日流量">
                                        {trafficPair(detail.status.tcpTraffic, 'daily')}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="本月流量">
                                        {trafficPair(detail.status.tcpTraffic, 'monthly')}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="今日 VPN">
                                        {trafficPair(detail.status.vpnTraffic, 'daily')}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="本月 VPN">
                                        {trafficPair(detail.status.vpnTraffic, 'monthly')}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="ttyd">
                                        {detail.capability.terminal ? (
                                            <Tag color="success">已检测</Tag>
                                        ) : (
                                            <Tag>未安装</Tag>
                                        )}
                                    </Descriptions.Item>
                                    <Descriptions.Item label="最近上报">
                                        {formatDateTime(detail.status.lastSeenAt)}
                                    </Descriptions.Item>
                                </Descriptions>
                            </div>
                            <Tabs
                                className="mt-3 min-h-0 min-w-0 flex-1 [&>.ant-tabs-body-holder]:flex [&>.ant-tabs-body-holder]:min-h-0 [&>.ant-tabs-body-holder]:flex-col [&_.ant-table-sticky-scroll]:hidden"
                                classNames={{ body: 'edge-node-detail-tab-scroll' }}
                                styles={{
                                    header: { flexShrink: 0 },
                                    body: {
                                        flex: '1 1 0',
                                        minHeight: 0,
                                        minWidth: 0,
                                        overflowX: 'hidden',
                                        overflowY: 'auto',
                                    },
                                }}
                                activeKey={detailTab}
                                onChange={setDetailTab}
                                items={[
                                    ...(detail.capability.externalIo?.supported
                                        ? [
                                              {
                                                  key: 'io',
                                                  label: 'IO',
                                                  children: (
                                                      <NodeIoTab
                                                          key={detail.id}
                                                          scope={eventScope}
                                                          canControl={canConfig}
                                                      />
                                                  ),
                                              },
                                          ]
                                        : []),
                                    {
                                        key: 'networks',
                                        label: `逻辑接口 (${detail.networks?.length ?? 0})`,
                                        children: (
                                            <>
                                                <Flex
                                                    justify="space-between"
                                                    align="center"
                                                    gap={12}
                                                    className="mb-3"
                                                >
                                                    <HelpTip title="查看逻辑接口及其物理网卡绑定关系" />
                                                    {detail.enrollmentStatus === 'approved' &&
                                                        canConfig && (
                                                            <Tooltip
                                                                title={
                                                                    detail.capability
                                                                        .networkConfig &&
                                                                    detail.capability
                                                                        .networkConfigVersion >= 3
                                                                        ? '集中编辑并原子下发网络配置'
                                                                        : `节点代理 ${detail.softwareVersion || '当前版本'} 过旧，请升级至 0.3.70`
                                                                }
                                                            >
                                                                <span>
                                                                    <Button
                                                                        icon={<GlobalOutlined />}
                                                                        disabled={
                                                                            !detail.capability
                                                                                .networkConfig ||
                                                                            detail.capability
                                                                                .networkConfigVersion <
                                                                                3
                                                                        }
                                                                        onClick={() =>
                                                                            void showNetworkManager(
                                                                                detail
                                                                            )
                                                                        }
                                                                    >
                                                                        管理网络接口
                                                                    </Button>
                                                                </span>
                                                            </Tooltip>
                                                        )}
                                                </Flex>
                                                <Table
                                                    rowKey="name"
                                                    size="small"
                                                    pagination={false}
                                                    columns={networkInfoColumns}
                                                    dataSource={detail.networks ?? []}
                                                    sticky={detailTableSticky}
                                                    scroll={{ x: 'max-content' }}
                                                />
                                            </>
                                        ),
                                    },
                                    {
                                        key: 'interfaces',
                                        label: `物理网卡 (${physicalNetworkInterfaces(detail.interfaces ?? []).length})`,
                                        children: (
                                            <Table
                                                rowKey="name"
                                                size="small"
                                                pagination={false}
                                                columns={interfaceColumns}
                                                dataSource={physicalNetworkInterfaces(
                                                    detail.interfaces ?? []
                                                )}
                                                sticky={detailTableSticky}
                                                scroll={{ x: 'max-content' }}
                                            />
                                        ),
                                    },
                                    {
                                        key: 'serial',
                                        label: `串口 (${detail.serialPorts?.length ?? 0})`,
                                        children: (
                                            <Table
                                                rowKey="path"
                                                size="small"
                                                pagination={false}
                                                columns={serialColumns}
                                                dataSource={detail.serialPorts ?? []}
                                                sticky={detailTableSticky}
                                                scroll={{ x: 'max-content' }}
                                            />
                                        ),
                                    },
                                    {
                                        key: 'dtu',
                                        label: 'DTU 透传',
                                        children:
                                            detailTab === 'dtu' ? (
                                                <DtuPanel node={detail} scope={eventScope} />
                                            ) : null,
                                    },
                                    {
                                        key: 'modbus_gateway',
                                        label: 'Modbus 网关',
                                        children:
                                            detailTab === 'modbus_gateway' ? (
                                                <ModbusGatewayPanel
                                                    key={detail.id}
                                                    node={detail}
                                                    canConfig={canConfig}
                                                />
                                            ) : null,
                                    },
                                    {
                                        key: 'config',
                                        label: '设备配置',
                                        children: (
                                            <>
                                                <Flex
                                                    justify="space-between"
                                                    align="center"
                                                    gap={12}
                                                    className="mb-3"
                                                >
                                                    <HelpTip title="查看平台目标版本与节点实际应用版本" />
                                                    {detail.enrollmentStatus === 'approved' &&
                                                        canConfig &&
                                                        detail.capability.deviceConfig && (
                                                            <Button
                                                                icon={<SyncOutlined />}
                                                                loading={
                                                                    deviceConfigSync.isPending &&
                                                                    deviceConfigSync.variables ===
                                                                        detail.id
                                                                }
                                                                onClick={() =>
                                                                    deviceConfigSync.mutate(
                                                                        detail.id
                                                                    )
                                                                }
                                                            >
                                                                同步设备配置
                                                            </Button>
                                                        )}
                                                </Flex>
                                                <Descriptions
                                                    bordered
                                                    size="small"
                                                    column={{ xs: 1, sm: 2 }}
                                                >
                                                    <Descriptions.Item label="状态">
                                                        {statusTag(detail.status.config.state)}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="配置版本">
                                                        {formatConfigVersions(
                                                            detail.status.config.activeVersion,
                                                            detail.status.config.desiredVersion
                                                        )}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="节点已应用版本">
                                                        {validConfigTimestamp(
                                                            detail.status.config.activeVersion
                                                        )
                                                            ? detail.status.config.activeVersion
                                                            : '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="平台目标版本">
                                                        {validConfigTimestamp(
                                                            detail.status.config.desiredVersion
                                                        )
                                                            ? detail.status.config.desiredVersion
                                                            : '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="结果" span={2}>
                                                        {detail.status.config.message || '-'}
                                                    </Descriptions.Item>
                                                </Descriptions>
                                            </>
                                        ),
                                    },
                                    {
                                        key: 'mobile',
                                        label: '移动网络',
                                        children: (
                                            <>
                                                <Descriptions
                                                    bordered
                                                    size="small"
                                                    column={{ xs: 1, sm: 2 }}
                                                >
                                                    <Descriptions.Item label="4G 状态">
                                                        {mobileState(detail)}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="SIM 状态">
                                                        {simStateText(detail.mobile.simState)}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="ICCID" span={2}>
                                                        <span className="break-all font-mono">
                                                            {detail.mobile.iccid || '-'}
                                                        </span>
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="运营商">
                                                        {operatorName(detail.mobile.operator) ||
                                                            '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="信号">
                                                        {detail.mobile.available
                                                            ? `${detail.mobile.signal.percent}%${
                                                                  detail.mobile.signal.rssiDbm !==
                                                                  -1
                                                                      ? ` · ${detail.mobile.signal.rssiDbm} dBm`
                                                                      : ''
                                                              }`
                                                            : '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="APN">
                                                        {detail.mobile.apn || '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="网络注册">
                                                        {detail.mobile.registered
                                                            ? '已注册'
                                                            : '未注册'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="IPv4">
                                                        {detail.mobile.ipv4 || '-'}
                                                    </Descriptions.Item>
                                                </Descriptions>
                                            </>
                                        ),
                                    },
                                    {
                                        key: 'vpn',
                                        label: 'VPN',
                                        children: <EdgeVpnPanel node={detail} scope={eventScope} />,
                                    },
                                    {
                                        key: 'tasks',
                                        label: '任务记录',
                                        children: (
                                            <Table
                                                rowKey="id"
                                                size="small"
                                                pagination={false}
                                                columns={taskColumns}
                                                dataSource={(detail.tasks ?? []).filter(
                                                    (item) => item.taskType !== 'firmware'
                                                )}
                                                sticky={detailTableSticky}
                                                scroll={{ x: 'max-content' }}
                                                locale={{ emptyText: '暂无任务记录' }}
                                            />
                                        ),
                                    },
                                    {
                                        key: 'firmware',
                                        label: '固件',
                                        children: (
                                            <>
                                                <Flex
                                                    justify="space-between"
                                                    align="center"
                                                    gap={12}
                                                    className="mb-3"
                                                >
                                                    <HelpTip title="查看当前版本、刷写进度与历史升级记录" />
                                                    {detail.enrollmentStatus === 'approved' &&
                                                        canFirmware &&
                                                        detail.capability.firmwareUpdate && (
                                                            <Button
                                                                danger
                                                                icon={<UploadOutlined />}
                                                                onClick={() => showFirmware(detail)}
                                                            >
                                                                上传固件并刷写
                                                            </Button>
                                                        )}
                                                </Flex>
                                                <Descriptions
                                                    bordered
                                                    size="small"
                                                    column={{ xs: 1, sm: 2 }}
                                                    className="mb-3"
                                                >
                                                    <Descriptions.Item label="当前版本">
                                                        {detail.softwareVersion || '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="升级状态">
                                                        {detail.firmware.state
                                                            ? statusTag(detail.firmware.state)
                                                            : '-'}
                                                    </Descriptions.Item>
                                                    <Descriptions.Item label="当前进度" span={2}>
                                                        {detail.firmware.state === 'accepted' ||
                                                        detail.firmware.state === 'running' ? (
                                                            <Progress
                                                                percent={
                                                                    detail.firmware.progressPercent
                                                                }
                                                                size="small"
                                                                status="active"
                                                                format={(percent) =>
                                                                    `${percent ?? 0}% · ${formatBytes(detail.firmware.downloadedBytes)} / ${formatBytes(detail.firmware.totalBytes)}`
                                                                }
                                                            />
                                                        ) : (
                                                            detail.firmware.message || '-'
                                                        )}
                                                    </Descriptions.Item>
                                                </Descriptions>
                                                <Table
                                                    rowKey="id"
                                                    size="small"
                                                    pagination={false}
                                                    columns={taskColumns}
                                                    dataSource={(detail.tasks ?? []).filter(
                                                        (item) => item.taskType === 'firmware'
                                                    )}
                                                    locale={{ emptyText: '暂无固件升级记录' }}
                                                    sticky={detailTableSticky}
                                                    scroll={{ x: 'max-content' }}
                                                />
                                            </>
                                        ),
                                    },
                                    {
                                        key: 'events',
                                        label: '运行事件',
                                        children: !detail.status.online ? (
                                            <Empty description="节点当前离线，无法读取运行事件" />
                                        ) : !detail.capability.logs ? (
                                            <Empty
                                                description={`节点代理 ${detail.softwareVersion || '当前版本'} 过旧，请升级至 0.3.70 后查看运行事件`}
                                            />
                                        ) : (
                                            <>
                                                <Flex
                                                    justify="space-between"
                                                    align="center"
                                                    gap={12}
                                                    className="mb-3"
                                                >
                                                    <Space>
                                                        <Select<Edge.LogSetting>
                                                            className="w-[140px]"
                                                            placeholder="日志级别"
                                                            title="默认 SILENT；其他级别开启后 5 分钟自动恢复，再次设置重新计时。"
                                                            value={nodeLogLevel}
                                                            loading={logLevelControl.isPending}
                                                            disabled={!canConfig}
                                                            onSelect={(value) => {
                                                                if (selectedId) {
                                                                    pendingLogLevelRef.current = {
                                                                        nodeId: selectedId,
                                                                        previous:
                                                                            detail.status.log
                                                                                ?.level,
                                                                        target: value,
                                                                    };
                                                                }
                                                                setNodeLogLevel(value);
                                                                if (selectedId)
                                                                    logLevelControl.mutate(
                                                                        {
                                                                            id: selectedId,
                                                                            data: { level: value },
                                                                        },
                                                                        {
                                                                            onSuccess: () =>
                                                                                void refreshEventLogs(),
                                                                            onError: () => {
                                                                                pendingLogLevelRef.current =
                                                                                    null;
                                                                                setNodeLogLevel(
                                                                                    detail.status
                                                                                        .log?.level
                                                                                );
                                                                            },
                                                                        }
                                                                    );
                                                            }}
                                                            options={[
                                                                {
                                                                    value: 'silent',
                                                                    label: 'SILENT',
                                                                },
                                                                { value: 'debug', label: 'DEBUG' },
                                                                { value: 'info', label: 'INFO' },
                                                                { value: 'warn', label: 'WARN' },
                                                                { value: 'error', label: 'ERROR' },
                                                            ]}
                                                        />
                                                        <Select<Edge.LogLevel>
                                                            allowClear
                                                            className="w-[140px]"
                                                            placeholder="筛选级别"
                                                            value={logLevel}
                                                            onChange={(value) => setLogLevel(value)}
                                                            options={[
                                                                { value: 'debug', label: 'debug' },
                                                                { value: 'info', label: 'info' },
                                                                { value: 'warn', label: 'warn' },
                                                                { value: 'error', label: 'error' },
                                                            ]}
                                                        />
                                                    </Space>
                                                    <Button
                                                        icon={<ReloadOutlined />}
                                                        loading={eventLogsLoading}
                                                        onClick={() => void refreshEventLogs()}
                                                    >
                                                        刷新
                                                    </Button>
                                                </Flex>
                                                <Table
                                                    rowKey={(item, index) =>
                                                        `${item.time}-${item.source}-${index ?? 0}`
                                                    }
                                                    size="small"
                                                    pagination={false}
                                                    loading={eventLogsLoading}
                                                    columns={logColumns}
                                                    dataSource={eventLogs?.lines ?? []}
                                                    locale={{ emptyText: '暂无运行事件' }}
                                                    sticky={detailTableSticky}
                                                    scroll={{ x: 'max-content' }}
                                                />
                                            </>
                                        ),
                                    },
                                ]}
                            />
                        </div>
                    </EdgeDetailTableStickyContext>
                )}
            </Drawer>

            <FormModal
                open={networkManagerOpen}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                onCancel={() => {
                    if (networkOpen) {
                        setNetworkOpen(false);
                        setEditingNetwork(undefined);
                    } else {
                        setNetworkManagerOpen(false);
                    }
                }}
                afterClose={() => {
                    setNetworkNode(undefined);
                    setNetworkDraft([]);
                    setNetworkUplinkPreference(undefined);
                    setNetworkSwitchMode(false);
                    setNetworkOpen(false);
                    setEditingNetwork(undefined);
                }}
                onOk={() => (networkOpen ? networkForm.submit() : submitNetworkDraft())}
                okText={networkOpen ? '保存修改' : '保存并下发全部配置'}
                cancelText={networkOpen ? '返回接口列表' : '取消'}
                confirmLoading={!networkOpen && network.isPending}
                okButtonProps={{
                    disabled: !networkOpen && !hasNetworkChanges,
                }}
                title={`${networkOpen ? (editingNetwork ? '编辑网络接口' : '添加网络接口') : '网络接口'}${networkNode ? ` · ${networkNode.name || networkNode.imei}` : ''}`}
                forceRender
                destroyOnHidden
            >
                {networkOpen ? (
                    <Form
                        form={networkForm}
                        layout="vertical"
                        onFinish={(values) => {
                            const parsed = validateForm(
                                networkForm,
                                networkInterfaceSchema,
                                values.mode === 'dhcp' && supportsDhcpServer
                                    ? {
                                          ...values,
                                          dhcpServer:
                                              editingNetwork?.dhcpServer === undefined
                                                  ? undefined
                                                  : false,
                                      }
                                    : values
                            );
                            if (!parsed) return;
                            const editingKey = editingNetwork
                                ? (editingNetwork.sourceName ?? editingNetwork.name)
                                : undefined;
                            const duplicateName = networkDraft.some(
                                (item) =>
                                    (item.sourceName ?? item.name) !== editingKey &&
                                    (item.name === parsed.name ||
                                        (item.operation === 'delete' &&
                                            (item.sourceName ?? item.name) === parsed.name))
                            );
                            if (duplicateName) {
                                void message.error(
                                    `逻辑接口名称「${parsed.name}」已存在或正待删除，请直接编辑原接口`
                                );
                                return;
                            }
                            const requestedDevices = parsed.bridge
                                ? (parsed.bridgePorts ?? [])
                                : parsed.device
                                  ? [parsed.device]
                                  : [];
                            const conflictDevice = requestedDevices.find((port) =>
                                assignedNetworkDevices.has(port)
                            );
                            if (conflictDevice) {
                                void message.error(`物理网卡「${conflictDevice}」已被其他接口占用`);
                                return;
                            }
                            const draft: NetworkDraftItem = {
                                ...parsed,
                                operation: 'upsert',
                                sourceName: editingNetwork?.sourceName,
                                original: editingNetwork?.original ?? false,
                                dirty: true,
                                up: editingNetwork?.up,
                            };
                            setNetworkDraft((current) =>
                                editingNetwork
                                    ? current.map((item) =>
                                          (item.sourceName ?? item.name) ===
                                          (editingNetwork.sourceName ?? editingNetwork.name)
                                              ? draft
                                              : item
                                      )
                                    : [...current, draft]
                            );
                            setNetworkOpen(false);
                            setEditingNetwork(undefined);
                        }}
                    >
                        <Form.Item name="operation" hidden>
                            <Input />
                        </Form.Item>
                        <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                            <Form.Item label="逻辑接口名称" name="name" required>
                                <Input maxLength={15} placeholder="例如 lan" />
                            </Form.Item>
                            <Form.Item label="地址方式" name="mode" required>
                                <Select
                                    options={[
                                        { value: 'dhcp', label: 'DHCP 客户端' },
                                        { value: 'static', label: '静态 IPv4' },
                                    ]}
                                    onChange={(value) => {
                                        if (value === 'dhcp') {
                                            networkForm.setFieldsValue({
                                                ip: '',
                                                prefixLength: 0,
                                                gateway: '',
                                            });
                                        }
                                    }}
                                />
                            </Form.Item>
                        </div>
                        <Form.Item label="创建网桥" name="bridge" valuePropName="checked">
                            <Switch
                                onChange={(checked) =>
                                    networkForm.setFieldsValue(
                                        checked ? { device: '' } : { bridgePorts: [] }
                                    )
                                }
                            />
                        </Form.Item>
                        {networkBridge ? (
                            <Form.Item label="网桥成员" name="bridgePorts" required>
                                <Select
                                    mode="multiple"
                                    options={networkDeviceOptions}
                                    placeholder="选择一个或多个物理网卡"
                                    optionFilterProp="label"
                                    showSearch
                                />
                            </Form.Item>
                        ) : (
                            <Form.Item label="物理网卡" name="device" required>
                                <Select
                                    options={networkDeviceOptions}
                                    placeholder="选择物理网卡"
                                    optionFilterProp="label"
                                    showSearch
                                />
                            </Form.Item>
                        )}
                        {networkMode === 'static' && (
                            <>
                                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                    <Form.Item label="IPv4 地址" name="ip" required>
                                        <Input placeholder="192.168.1.1" />
                                    </Form.Item>
                                    <Form.Item label="IPv4 前缀长度" name="prefixLength" required>
                                        <InputNumber className="w-full" min={1} max={30} />
                                    </Form.Item>
                                </div>
                                <Form.Item label="网关（可选）" name="gateway">
                                    <Input placeholder="192.168.1.254" />
                                </Form.Item>
                                {supportsDhcpServer && (
                                    <Form.Item
                                        label={DHCP_SERVER_LABEL}
                                        name="dhcpServer"
                                        getValueProps={(value?: boolean) => ({
                                            checked: value ?? false,
                                        })}
                                    >
                                        <Switch />
                                    </Form.Item>
                                )}
                            </>
                        )}
                    </Form>
                ) : (
                    <>
                        {networkNode && (
                            <ManagedNetworkControls
                                capability={networkNode.capability}
                                uplinkPreference={pendingUplinkPreference}
                                switchMode={pendingSwitchMode}
                                manualChanges={hasManualNetworkChanges}
                                disabled={network.isPending}
                                onUplinkPreferenceChange={setNetworkUplinkPreference}
                                onSwitchModeChange={setNetworkSwitchMode}
                            />
                        )}
                        <Flex justify="space-between" align="center" gap={12} className="mb-3">
                            <HelpTip title="全部变更一次生效；手动修改网桥时，无线 AP 由节点自动加入对应网桥。" />
                            <Space>
                                <Button
                                    disabled={!hasNetworkChanges || network.isPending}
                                    onClick={() => {
                                        setNetworkUplinkPreference(undefined);
                                        setNetworkSwitchMode(false);
                                        setNetworkDraft(
                                            (networkNode?.networks ?? []).map((item) =>
                                                networkDraftFromReported(
                                                    item,
                                                    networkNode?.interfaces ?? []
                                                )
                                            )
                                        );
                                    }}
                                >
                                    撤销全部修改
                                </Button>
                                <Button
                                    type="primary"
                                    icon={<PlusOutlined />}
                                    disabled={hasManagedNetworkChanges}
                                    onClick={() => showNetworkEditor()}
                                >
                                    添加接口
                                </Button>
                            </Space>
                        </Flex>
                        <Table
                            rowKey={(item) => item.sourceName ?? item.name}
                            size="small"
                            pagination={false}
                            columns={networkDraftColumns}
                            dataSource={networkDraft}
                            scroll={{ x: 'max-content' }}
                        />
                        <div className="mt-4">
                            <div className="mb-1.5 flex items-center gap-1.5 text-sm font-medium text-slate-700">
                                <span>失联自动回滚</span>
                                <HelpTip title="节点先保存并应用整套 UCI 配置；若管理链路未恢复，再还原旧配置。" />
                            </div>
                            <InputNumber
                                min={30}
                                max={300}
                                suffix="秒"
                                className="w-40"
                                value={networkRollbackTimeoutSec}
                                onChange={(value) => setNetworkRollbackTimeoutSec(value ?? 60)}
                            />
                        </div>
                    </>
                )}
            </FormModal>

            <FormModal
                open={renameOpen}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                title={`修改节点名称${renamingNode ? ` · ${renamingNode.imei}` : ''}`}
                onCancel={() => setRenameOpen(false)}
                afterClose={() => setRenamingNode(undefined)}
                onOk={() => nameForm.submit()}
                confirmLoading={nodeName.isPending}
                forceRender
                destroyOnHidden
            >
                <Form
                    form={nameForm}
                    layout="vertical"
                    onFinish={(values) => {
                        const parsed = validateForm(nameForm, nodeNameSchema, values);
                        if (parsed && renamingNode)
                            nodeName.mutate(
                                { id: renamingNode.id, data: parsed },
                                { onSuccess: () => setRenameOpen(false) }
                            );
                    }}
                >
                    <Form.Item label="节点名称" name="name" required>
                        <Input maxLength={100} showCount placeholder="请输入节点名称" />
                    </Form.Item>
                </Form>
            </FormModal>

            <FormModal
                open={groupOpen}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                title={`设置节点分组${groupingNode ? ` · ${groupingNode.name || groupingNode.imei}` : ''}`}
                onCancel={() => setGroupOpen(false)}
                afterClose={() => setGroupingNode(undefined)}
                onOk={() => groupForm.submit()}
                confirmLoading={nodeGroup.isPending}
                forceRender
                destroyOnHidden
            >
                <Form
                    form={groupForm}
                    layout="vertical"
                    onFinish={(values) => {
                        if (!groupingNode) return;
                        nodeGroup.mutate(
                            {
                                id: groupingNode.id,
                                data: { groupId: values.groupId || '' },
                            },
                            { onSuccess: () => setGroupOpen(false) }
                        );
                    }}
                >
                    <Form.Item label="所属分组" name="groupId">
                        <TreeSelect
                            allowClear
                            treeDefaultExpandAll
                            treeData={edgeGroupOptions}
                            placeholder="不选则为未分组"
                        />
                    </Form.Item>
                </Form>
            </FormModal>

            <FormModal
                open={firmwareOpen}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                title={`上传固件并刷写${firmwareNode ? ` · ${firmwareNode.name || firmwareNode.imei}` : ''}`}
                onCancel={() => {
                    if (firmwareUpgrade.isPending) return;
                    setFirmwareOpen(false);
                }}
                afterClose={() => {
                    setFirmwareNode(undefined);
                    setFirmwareUploadProgress(undefined);
                    firmwareUpgrade.reset();
                }}
                onOk={() => firmwareForm.submit()}
                okButtonProps={{ danger: true, disabled: !firmwareFile }}
                cancelButtonProps={{ disabled: firmwareUpgrade.isPending }}
                closable={!firmwareUpgrade.isPending}
                keyboard={!firmwareUpgrade.isPending}
                maskClosable={!firmwareUpgrade.isPending}
                confirmLoading={firmwareUpgrade.isPending}
                destroyOnHidden
            >
                <Form
                    form={firmwareForm}
                    layout="vertical"
                    onFinish={(values) => {
                        const parsed = validateForm(firmwareForm, firmwareUpgradeSchema, values);
                        if (parsed && firmwareNode) {
                            setFirmwareUploadProgress({
                                loadedBytes: 0,
                                totalBytes: parsed.file.size,
                                percent: 0,
                            });
                            firmwareUpgrade.mutate(
                                {
                                    id: firmwareNode.id,
                                    data: parsed,
                                    onProgress: setFirmwareUploadProgress,
                                },
                                {
                                    onSuccess: () => {
                                        setFirmwareOpen(false);
                                    },
                                }
                            );
                        }
                    }}
                >
                    <Form.Item
                        label="当前节点固件文件"
                        name="file"
                        required
                        tooltip="最大 128 MiB。上传完成后平台计算 SHA-256，并立即只向当前节点下发；刷写重启后，固件版本以节点实际报告为准。"
                        getValueFromEvent={(event) => event?.fileList?.[0]?.originFileObj}
                    >
                        <Upload
                            beforeUpload={() => false}
                            maxCount={1}
                            accept=".bin,.img"
                            disabled={firmwareUpgrade.isPending}
                        >
                            <Button disabled={firmwareUpgrade.isPending}>选择固件</Button>
                        </Upload>
                    </Form.Item>
                    {firmwareUploadProgress && (
                        <div className="mb-5 rounded-lg border border-slate-200 bg-slate-50 px-4 py-3">
                            <Flex justify="space-between" gap={12} className="mb-2 text-xs">
                                <span className="font-medium text-slate-700">
                                    {firmwareUpgrade.isError
                                        ? '上传失败，可直接重试'
                                        : firmwareUploadProgress.percent >= 100
                                          ? '上传完成，平台正在校验并创建刷写任务'
                                          : '正在上传固件到平台'}
                                </span>
                                <span className="shrink-0 text-slate-500">
                                    {formatBytes(firmwareUploadProgress.loadedBytes)} /{' '}
                                    {formatBytes(firmwareUploadProgress.totalBytes)}
                                </span>
                            </Flex>
                            <Progress
                                percent={firmwareUploadProgress.percent}
                                status={firmwareUpgrade.isError ? 'exception' : 'active'}
                                size="small"
                            />
                        </div>
                    )}
                    <Form.Item
                        label="保留 UCI 配置"
                        name="keepSettings"
                        valuePropName="checked"
                        extra={
                            <span className="text-red-500">
                                节点将下载固件、校验大小和 SHA-256，然后调用
                                sysupgrade；请确认固件与目标硬件完全匹配。
                            </span>
                        }
                    >
                        <Switch />
                    </Form.Item>
                </Form>
            </FormModal>
            {serialDebug && (
                <SerialDebugModal {...serialDebug} onClose={() => setSerialDebug(undefined)} />
            )}
            <TerminalModal
                nodeId={terminalNode?.id}
                open={terminalOpen}
                onClose={() => {
                    setTerminalOpen(false);
                    setTerminalNode(undefined);
                }}
            />
        </PageContainer>
    );
}

export default EdgeNodePage;

function DtuPacketInput({
    value = '',
    onChange,
    id,
}: {
    value?: string;
    onChange?: (value: string) => void;
    id?: string;
}) {
    const [format, setFormat] = useState<'hex' | 'ascii'>('hex');
    const [error, setError] = useState('');
    const bytes = value.match(/.{2}/g) ?? [];
    const asciiAvailable =
        /^(?:[0-9a-fA-F]{2})*$/.test(value) &&
        bytes.every((byte) => Number.parseInt(byte, 16) <= 127);
    const currentFormat = format === 'ascii' && asciiAvailable ? 'ascii' : 'hex';
    return (
        <div className="flex flex-col gap-1.5">
            <div className="grid grid-cols-1 gap-2 sm:grid-cols-[100px_minmax(0,1fr)]">
                <Select<'hex' | 'ascii'>
                    className="w-full"
                    value={currentFormat}
                    options={[
                        { value: 'hex', label: 'HEX' },
                        { value: 'ascii', label: 'ASCII', disabled: !asciiAvailable },
                    ]}
                    onChange={(next) => {
                        setFormat(next);
                        setError('');
                    }}
                />
                <Input.TextArea
                    id={id}
                    rows={2}
                    placeholder={
                        currentFormat === 'hex'
                            ? '十六进制字节，例如 01020304（留空不启用）'
                            : 'ASCII 文本（留空不启用）'
                    }
                    maxLength={currentFormat === 'ascii' ? 256 : 512}
                    status={error ? 'error' : undefined}
                    value={
                        currentFormat === 'ascii'
                            ? bytes
                                  .map((byte) => String.fromCharCode(Number.parseInt(byte, 16)))
                                  .join('')
                            : value
                    }
                    onChange={(event) => {
                        if (currentFormat === 'hex') {
                            setError('');
                            onChange?.(event.target.value);
                            return;
                        }
                        const parsed = dtuAsciiPacketSchema.safeParse(event.target.value);
                        if (!parsed.success) {
                            setError(parsed.error.issues[0]?.message ?? 'ASCII 内容无效');
                            return;
                        }
                        setError('');
                        onChange?.(parsed.data);
                    }}
                />
            </div>
            {error && <span className="text-xs text-red-500">{error}</span>}
        </div>
    );
}

function DtuPanel({ node, scope }: { node: Edge.Node; scope: Edge.EventScope }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { has } = usePermissions();
    const query = useDtuChannels(scope);
    const save = useDtuSave(node.id);
    const remove = useDtuDelete(node.id);
    const [editing, setEditing] = useState(false);
    const [traceChannel, setTraceChannel] = useState<string>();
    const [pendingDebug, setPendingDebug] = useState<{
        channelId: string;
        value: boolean;
    } | null>(null);
    const [form] = Form.useForm<Edge.DtuChannel>();
    const mode = Form.useWatch('southMode', form);
    const canWrite = has('iot:edge:config') && query.data?.supported;
    const channels = query.data?.channels ?? [];
    const selected = channels.find((item) => item.channelId === traceChannel);
    const displayedDebugEnabled =
        pendingDebug && selected && pendingDebug.channelId === selected.channelId
            ? pendingDebug.value
            : (selected?.debugEnabled ?? false);
    useEffect(() => {
        if (
            pendingDebug &&
            selected &&
            pendingDebug.channelId === selected.channelId &&
            (selected.debugEnabled ?? false) === pendingDebug.value
        ) {
            setPendingDebug(null);
        }
    }, [pendingDebug, selected]);
    const edit = (channel?: Edge.DtuChannel) => {
        form.resetFields();
        form.setFieldsValue(
            channel ?? {
                channelId: createUuid(),
                name: '',
                enabled: true,
                southMode: 'tcp_server',
                southHost: '0.0.0.0',
                southPort: 5000,
                northHost: '',
                northPort: 9000,
                serialPath: node.serialPorts?.[0]?.path,
                baudRate: 9600,
                dataBits: 8,
                stopBits: 1,
                parity: 'none',
                rs485: node.serialPorts?.[0]?.rs485 ?? false,
                maxClients: 8,
                queueBytes: 32768,
                serialFrameMs: 20,
                uplinkOnly: false,
                registrationHex: '',
                heartbeatHex: '',
                heartbeatIntervalSec: 0,
                debugEnabled: false,
            }
        );
        setEditing(true);
    };
    const states: Record<string, string> = {
        connected: '已连接',
        connecting: '连接中',
        reconnecting: '等待重连',
        listening: '监听中',
    };
    const columns: ColumnsType<Edge.DtuChannel> = [
        {
            title: '通道',
            dataIndex: 'name',
            width: 150,
            render: (name, row) => (
                <Space>
                    <span>{name}</span>
                    {!row.enabled && <Tag>停用</Tag>}
                </Space>
            ),
        },
        {
            title: '南向设备',
            width: 210,
            render: (_, row) => (
                <div>
                    <div>
                        {row.southMode === 'serial'
                            ? `${row.serialPath} · ${row.baudRate ?? 9600} · ${row.dataBits ?? 8}${row.parity === 'even' ? 'E' : row.parity === 'odd' ? 'O' : 'N'}${row.stopBits ?? 1}`
                            : `${row.southMode === 'tcp_server' ? 'TCP Server' : 'TCP Client'} ${row.southHost}:${row.southPort}`}
                    </div>
                    <span className="text-xs text-slate-500">
                        {row.enabled
                            ? (states[row.status?.southState ?? ''] ?? '等待应用')
                            : '已停用'}{' '}
                        · {row.status?.clientCount ?? 0} 个连接
                    </span>
                </div>
            ),
        },
        {
            title: '北向 TCP 服务器',
            width: 190,
            render: (_, row) => (
                <div>
                    {row.northHost}:{row.northPort}
                    <div className="text-xs text-slate-500">
                        {row.enabled
                            ? (states[row.status?.northState ?? ''] ?? '等待应用')
                            : '已停用'}
                    </div>
                </div>
            ),
        },
        {
            title: '转发字节',
            width: 160,
            render: (_, row) => (
                <div>
                    上行 {row.status?.upstreamBytes ?? 0}
                    <br />
                    下行 {row.status?.downstreamBytes ?? 0}
                    <div className="text-xs text-slate-500">
                        缓冲 {row.status?.queuedBytes ?? 0} B
                    </div>
                </div>
            ),
        },
        {
            title: '操作',
            width: 210,
            fixed: 'right',
            render: (_, row) => (
                <Space size={0}>
                    <Button type="link" disabled={!canWrite} onClick={() => edit(row)}>
                        配置
                    </Button>
                    <Button type="link" onClick={() => setTraceChannel(row.channelId)}>
                        调试
                    </Button>
                    <Popconfirm
                        title="删除此透传通道？"
                        onConfirm={() => remove.mutateAsync(row.channelId)}
                    >
                        <Button type="link" danger disabled={!canWrite}>
                            删除
                        </Button>
                    </Popconfirm>
                </Space>
            ),
        },
    ];
    return (
        <div className="flex min-h-0 flex-col gap-3">
            <LiveQueryError
                error={query.error ?? query.connectionError}
                retry={query.refetch}
                loading={query.isFetching}
            />
            {query.data && !query.data.supported && (
                <Alert type="warning" title="当前固件未声明 DTU 能力，请升级支持透传的固件" />
            )}
            <Flex justify="flex-end" align="center">
                <Space>
                    <Button onClick={() => void query.refetch()}>刷新</Button>
                    <Button
                        type="primary"
                        icon={<PlusOutlined />}
                        disabled={!canWrite || channels.length >= 8}
                        onClick={() => edit()}
                    >
                        新增通道
                    </Button>
                </Space>
            </Flex>
            <Table
                rowKey="channelId"
                size="small"
                loading={query.isLoading}
                dataSource={channels}
                columns={columns}
                pagination={false}
                sticky={detailTableSticky}
                scroll={{ x: 'max-content' }}
            />
            <FormModal
                title="透传通道配置"
                open={editing}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                onCancel={() => setEditing(false)}
                confirmLoading={save.isPending}
                onOk={async () => {
                    const value = validateForm(form, dtuChannelSchema, form.getFieldsValue(true));
                    if (!value) return;
                    await save.mutateAsync(value);
                    setEditing(false);
                }}
            >
                <Form form={form} layout="vertical">
                    <Form.Item name="channelId" hidden>
                        <Input />
                    </Form.Item>
                    <Divider titlePlacement="start" plain className="!mt-0 !mb-4">
                        基础与南向连接
                    </Divider>
                    <Form.Item name="name" label="通道名称" required>
                        <Input maxLength={100} />
                    </Form.Item>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item name="enabled" label="启用透传" valuePropName="checked">
                            <Switch />
                        </Form.Item>
                        <Form.Item name="southMode" label="南向连接">
                            <Select
                                options={[
                                    { value: 'serial', label: '串口' },
                                    { value: 'tcp_client', label: 'TCP Client（连接设备）' },
                                    { value: 'tcp_server', label: 'TCP Server（设备接入）' },
                                ]}
                            />
                        </Form.Item>
                    </div>
                    {mode === 'serial' ? (
                        <>
                            <Form.Item name="serialPath" label="独占串口" required>
                                <Select
                                    options={node.serialPorts?.map((port) => ({
                                        value: port.path,
                                        label: `${port.displayName || port.path} (${port.path})`,
                                    }))}
                                />
                            </Form.Item>
                            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                <Form.Item name="baudRate" label="波特率">
                                    <Select
                                        options={[
                                            300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 57600,
                                            115200, 230400,
                                        ].map((value) => ({ value, label: String(value) }))}
                                    />
                                </Form.Item>
                                <Form.Item name="dataBits" label="数据位">
                                    <Select
                                        options={[5, 6, 7, 8].map((value) => ({
                                            value,
                                            label: String(value),
                                        }))}
                                    />
                                </Form.Item>
                                <Form.Item name="parity" label="校验">
                                    <Select
                                        options={[
                                            { value: 'none', label: '无 (N)' },
                                            { value: 'even', label: '偶校验 (E)' },
                                            { value: 'odd', label: '奇校验 (O)' },
                                        ]}
                                    />
                                </Form.Item>
                                <Form.Item name="stopBits" label="停止位">
                                    <Select
                                        options={[
                                            { value: 1, label: '1' },
                                            { value: 2, label: '2' },
                                        ]}
                                    />
                                </Form.Item>
                                <Form.Item name="rs485" label="RS485" valuePropName="checked">
                                    <Switch />
                                </Form.Item>
                                <Form.Item name="serialFrameMs" label="空闲组帧间隔">
                                    <InputNumber
                                        min={0}
                                        max={1000}
                                        suffix="ms"
                                        className="w-full"
                                    />
                                </Form.Item>
                            </div>
                        </>
                    ) : (
                        <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                            <Form.Item
                                name="southHost"
                                label={mode === 'tcp_server' ? '监听地址' : '设备地址'}
                                required
                            >
                                <Input />
                            </Form.Item>
                            <Form.Item name="southPort" label="南向端口" required>
                                <InputNumber min={1} max={65535} className="w-full" />
                            </Form.Item>
                        </div>
                    )}
                    <Divider titlePlacement="start" plain className="!my-4">
                        北向服务与缓冲
                    </Divider>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item name="northHost" label="北向 TCP 服务器" required>
                            <Input placeholder="域名或 IP" />
                        </Form.Item>
                        <Form.Item name="northPort" label="北向端口" required>
                            <InputNumber min={1} max={65535} className="w-full" />
                        </Form.Item>
                    </div>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        {mode === 'tcp_server' && (
                            <Form.Item name="maxClients" label="TCP Server 客户端上限">
                                <InputNumber min={1} max={16} className="w-full" />
                            </Form.Item>
                        )}
                        <Form.Item name="queueBytes" label="单向缓冲大小">
                            <InputNumber
                                min={4096}
                                max={65536}
                                step={4096}
                                suffix="字节"
                                className="w-full"
                            />
                        </Form.Item>
                    </div>
                    <Divider titlePlacement="start" plain className="!my-4">
                        注册包、心跳与调试
                    </Divider>
                    <Form.Item name="registrationHex" label="注册包">
                        <DtuPacketInput />
                    </Form.Item>
                    <Form.Item name="heartbeatHex" label="心跳包">
                        <DtuPacketInput />
                    </Form.Item>
                    <Form.Item name="heartbeatIntervalSec" label="心跳间隔（0 关闭）">
                        <InputNumber min={0} max={86400} suffix="秒" className="w-full" />
                    </Form.Item>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item name="uplinkOnly" label="仅上行" valuePropName="checked">
                            <Switch />
                        </Form.Item>
                        <Form.Item name="debugEnabled" label="独立透传调试" valuePropName="checked">
                            <Switch />
                        </Form.Item>
                    </div>
                </Form>
            </FormModal>
            <FormModal
                title={`透传调试 · ${selected?.name ?? ''}`}
                open={Boolean(traceChannel)}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                onCancel={() => {
                    setTraceChannel(undefined);
                    setPendingDebug(null);
                }}
                footer={
                    <Button
                        onClick={() => {
                            setTraceChannel(undefined);
                            setPendingDebug(null);
                        }}
                    >
                        关闭窗口
                    </Button>
                }
            >
                {selected && (
                    <Space orientation="vertical" className="w-full" size="middle">
                        <Flex justify="space-between">
                            <span>透传调试</span>
                            <Switch
                                checked={displayedDebugEnabled}
                                disabled={!canWrite}
                                loading={save.isPending}
                                onChange={(debugEnabled) => {
                                    setPendingDebug({
                                        channelId: selected.channelId,
                                        value: debugEnabled,
                                    });
                                    save.mutate(
                                        { ...selected, debugEnabled },
                                        { onError: () => setPendingDebug(null) }
                                    );
                                }}
                            />
                        </Flex>
                        {selected.status?.error && (
                            <Alert type="warning" title={selected.status.error} />
                        )}
                        <span className="text-xs text-slate-500">
                            省略的调试事件：{selected.status?.omittedTraces ?? 0}
                        </span>
                        {selected.debugEnabled ? (
                            (selected.status?.traces ?? []).map((trace) => (
                                <div
                                    key={`${trace.monotonicMs}-${trace.sequence}`}
                                    className="rounded border border-slate-200 p-3"
                                >
                                    <Space>
                                        <Tag>{trace.direction}</Tag>
                                        <span>客户端 {trace.clientSlot ?? 0}</span>
                                        <span>{trace.totalBytes ?? 0} B</span>
                                    </Space>
                                    <pre className="mt-2 whitespace-pre-wrap break-all text-xs">
                                        {dtuTraceHex(trace.payload)}
                                    </pre>
                                </div>
                            ))
                        ) : (
                            <Empty description="透传调试已关闭" />
                        )}
                    </Space>
                )}
            </FormModal>
        </div>
    );
}

const gatewayValueTypes: Record<number, string> = {
    0: '未知',
    2: 'Bool',
    3: 'Int64',
    4: 'UInt64',
    5: 'Double',
    6: 'Int16',
    7: 'UInt16',
    8: 'Int32',
    9: 'UInt32',
    10: 'Float32',
};
function gatewayRegisterLayout(point: Edge.ModbusGatewayPoint) {
    if (point.registerType)
        return {
            prefix: point.registerType === 'DISCRETE_INPUT' ? '1X' : '4X',
            address: point.valueAddress,
            quantity: point.valueWords,
        };
    return { prefix: '4X', address: point.address + 2, quantity: 4 };
}
const gatewayMappingStates: Record<string, string> = {
    active: '已映射',
    disabled: '点位已停用',
    gateway_disabled: '网关已关闭',
    unsupported: '暂不支持映射',
    unmapped: '尚未分配',
    listener_error: '监听异常',
};
const modbusGatewayColumns: ColumnsType<GatewaySortRow> = [
    {
        title: '点位',
        dataIndex: 'name',
        render: (name, point) => (
            <div>
                <div>{name || point.elementId}</div>
                <div className="break-all text-xs text-gray-500">{point.elementId}</div>
            </div>
        ),
    },
    {
        title: '设备',
        dataIndex: 'deviceName',
        render: (name, point) => <Tooltip title={point.deviceId}>{name || point.deviceId}</Tooltip>,
    },
    {
        title: '映射状态',
        dataIndex: 'state',
        render: (value) => (
            <Tag
                color={
                    value === 'active'
                        ? 'success'
                        : value === 'listener_error'
                          ? 'error'
                          : value === 'unsupported'
                            ? 'warning'
                            : 'default'
                }
            >
                {gatewayMappingStates[value] ?? value}
            </Tag>
        ),
    },
    {
        title: '数据类型',
        dataIndex: 'valueType',
        render: (value, point) =>
            point.state === 'unsupported' || !point.hasMapping
                ? '-'
                : (gatewayValueTypes[value] ?? '不支持'),
    },
    {
        title: '地址',
        render: (_, point) =>
            point.hasMapping && point.state !== 'unsupported'
                ? point.addressPending
                    ? '待确认'
                    : `${gatewayRegisterLayout(point).prefix}${gatewayRegisterLayout(point).address}`
                : '-',
    },
    {
        title: '寄存器个数',
        render: (_, point) =>
            point.hasMapping && point.state !== 'unsupported'
                ? gatewayRegisterLayout(point).quantity
                : '-',
    },
    {
        title: '值',
        dataIndex: 'value',
        render: (value: string, point) => {
            if (!value) return '-';
            if (point.valueType !== 5 && point.valueType !== 10) return value;
            const numeric = Number(value);
            return Number.isFinite(numeric) ? numeric.toFixed(2) : value;
        },
    },
    { title: '单位', dataIndex: 'unit', render: (value) => value || '-' },
    { title: '源协议', dataIndex: 'sourceProtocol' },
    { title: '源地址 / 通道', dataIndex: 'sourceAddress' },
    {
        title: '源数据类型',
        dataIndex: 'sourceType',
        render: (value: string) =>
            value.replace(/[A-Z]+/g, (word) =>
                word === 'UINT' ? 'UInt' : word[0] + word.slice(1).toLowerCase()
            ),
    },
    {
        title: '源允许写入',
        dataIndex: 'writable',
        render: (value) => (value ? '是' : '否'),
    },
];

type GatewaySortRow = Edge.ModbusGatewayPoint & {
    id: string;
    sortable: boolean;
    addressPending?: boolean;
};
const gatewayPointSortable = (point: Edge.ModbusGatewayPoint) =>
    point.hasMapping && point.state === 'active';
type GatewayRegisterGroup = 'holding' | 'discrete' | 'unmapped';
const gatewayRegisterGroup = (point: Edge.ModbusGatewayPoint): GatewayRegisterGroup =>
    !point.hasMapping || point.state === 'unsupported'
        ? 'unmapped'
        : point.registerType === 'DISCRETE_INPUT'
          ? 'discrete'
          : 'holding';
const gatewayRegisterGroups = [
    { key: 'discrete', label: '1X 离散输入', color: 'blue' },
    { key: 'holding', label: '4X 保持寄存器', color: 'orange' },
    { key: 'unmapped', label: '未映射点位', color: 'default' },
] as const;

function ModbusGatewayPanel({ node, canConfig }: { node: Edge.Node; canConfig: boolean }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const canEdit = canConfig && node.capability.modbusGatewayConfig === true;
    const query = useModbusGateway(node.id, node.status.online);
    const save = useConfigureModbusGateway(node.id);
    const reorder = useReorderModbusGateway(node.id);
    const points = useModbusGatewayPoints(
        node.id,
        node.status.config?.activeVersion ?? 0,
        node.status.online && query.isSuccess
    );
    const [orderPreview, setOrderPreview] = useState<{
        nodeId: string;
        digest: string;
        readAt: number;
        rows: GatewaySortRow[];
    }>();
    const mappingRows = useMemo(
        () =>
            [...(points.data?.list ?? [])]
                .sort((a, b) =>
                    a.hasMapping !== b.hasMapping
                        ? a.hasMapping
                            ? -1
                            : 1
                        : a.hasMapping
                          ? a.address - b.address
                          : 0
                )
                .map((point) => ({
                    ...point,
                    id: `${point.deviceId}:${point.elementId}`,
                    sortable: gatewayPointSortable(point),
                })),
        [points.data]
    );
    const rows =
        orderPreview?.nodeId === node.id &&
        orderPreview.digest === points.data?.mappingDigest &&
        orderPreview.readAt === points.dataUpdatedAt
            ? orderPreview.rows
            : mappingRows;
    const canSort =
        canEdit &&
        node.status.online &&
        query.data?.enabled &&
        points.data?.orderSupported &&
        !save.isPending &&
        !reorder.isPending &&
        !points.isFetching &&
        !query.isFetching &&
        !points.isError &&
        !query.isError &&
        !reorder.isError;
    const registerGroups = useMemo(
        () =>
            gatewayRegisterGroups
                .map((group) => ({
                    ...group,
                    rows: rows.filter((point) => gatewayRegisterGroup(point) === group.key),
                }))
                .filter((group) => group.rows.length > 0),
        [rows]
    );
    const columns = useMemo<ColumnsType<GatewaySortRow>>(
        () =>
            canEdit
                ? [
                      {
                          title: '排序',
                          key: 'sort',
                          fixed: 'left',
                          render: () => <SortableGroupHandle />,
                      },
                      ...modbusGatewayColumns,
                  ]
                : modbusGatewayColumns,
        [canEdit]
    );
    async function savePointOrder(group: GatewayRegisterGroup, next: GatewaySortRow[]) {
        if (!canSort || !points.data) return;
        const source = mappingRows.filter((point) => gatewayRegisterGroup(point) === group);
        const active = source.filter(gatewayPointSortable);
        const desired = next.filter(gatewayPointSortable);
        if (
            desired.length !== active.length ||
            desired.some((point) => gatewayRegisterGroup(point) !== group)
        )
            return;
        if (desired.length < 2 || desired.every((point, index) => point.id === active[index]?.id))
            return;
        let index = 0;
        const reorderedGroup = source.map((point) => {
            if (!gatewayPointSortable(point)) return point;
            return { ...desired[index++], addressPending: true };
        });
        let groupIndex = 0;
        const reordered = mappingRows.map((point) =>
            gatewayRegisterGroup(point) === group ? reorderedGroup[groupIndex++] : point
        );
        setOrderPreview({
            nodeId: node.id,
            digest: points.data.mappingDigest,
            readAt: points.dataUpdatedAt,
            rows: reordered,
        });
        try {
            await reorder.mutateAsync({
                expectedDigest: points.data.mappingDigest,
                addresses: desired.map((point) => point.address),
            });
        } catch (error) {
            setOrderPreview(undefined);
            if (isGatewayUpgradeError(error)) return;
            throw error;
        }
    }
    async function refreshGateway() {
        const result = await query.refetch();
        if (!result.error) {
            const mapping = await points.refetch({ cancelRefetch: false });
            if (!mapping.error) {
                reorder.reset();
                setOrderPreview(undefined);
            }
        }
    }
    const [open, setOpen] = useState(false);
    const [form] = Form.useForm<Edge.ModbusGateway>();
    const options = (node.networks ?? [])
        .filter((item) => modbusGatewaySchema.shape.interfaceName.safeParse(item.name).success)
        .map((item) => ({ value: item.name, label: item.name }));
    const needsConfigUpgrade =
        !node.capability.modbusGatewayConfig || isGatewayUpgradeError(save.error);
    if (isGatewayUpgradeError(query.error))
        return <Alert type="info" title="请升级节点固件" role="status" showIcon />;
    return (
        <div className="flex min-w-0 w-full flex-col gap-4">
            <section aria-label="Modbus TCP 网关配置摘要与操作" className="min-w-0">
                <Flex align="center" justify="space-between" gap={8} wrap>
                    <Flex align="center" gap={12} wrap className="min-w-0">
                        <strong>Modbus TCP 网关</strong>
                        {query.data && (
                            <>
                                <span>
                                    {(!node.status.online || query.isError) && '上次读取：'}
                                    {query.data.enabled ? (
                                        <Tag color="success" className="m-0">
                                            已启用
                                        </Tag>
                                    ) : (
                                        <Tag className="m-0">已关闭</Tag>
                                    )}
                                </span>
                                <span>
                                    逻辑接口：{query.data.interfaceName || '未配置'}:
                                    {query.data.port}
                                </span>
                                <span>从站 ID：{query.data.unitId}</span>
                            </>
                        )}
                    </Flex>
                    <Space wrap className="shrink-0">
                        <Button
                            disabled={!node.status.online || save.isPending || reorder.isPending}
                            loading={query.isFetching}
                            onClick={() => void refreshGateway()}
                        >
                            读取当前配置
                        </Button>
                        {canConfig && !needsConfigUpgrade && (
                            <Button
                                type="primary"
                                disabled={
                                    !node.status.online ||
                                    !query.data ||
                                    query.isFetching ||
                                    query.isError ||
                                    reorder.isPending
                                }
                                onClick={() => {
                                    if (query.data) {
                                        save.reset();
                                        form.resetFields();
                                        form.setFieldsValue({
                                            ...query.data,
                                            interfaceName: options.some(
                                                (item) => item.value === query.data?.interfaceName
                                            )
                                                ? query.data.interfaceName
                                                : undefined,
                                        });
                                        setOpen(true);
                                    }
                                }}
                            >
                                配置网关
                            </Button>
                        )}
                    </Space>
                </Flex>
            </section>
            {canConfig && needsConfigUpgrade && (
                <Alert type="info" title="请升级节点固件" role="status" showIcon />
            )}
            {!node.status.online && (
                <Alert type="warning" title="节点离线，连接恢复后可读取和配置网关。" showIcon />
            )}
            {query.error && (
                <Alert
                    type="error"
                    title="无法读取网关配置"
                    description={query.error.message}
                    showIcon
                />
            )}
            {query.isPending && node.status.online && <Skeleton active />}
            <Flex justify="space-between" align="center" wrap gap={8}>
                <strong>
                    点位映射
                    {!node.status.online || query.isError || points.isError ? ' · 上次读取' : ''}
                    {points.data && (
                        <span className="ms-2 font-normal">共 {points.data.total} 个点位</span>
                    )}
                </strong>
                <span>
                    {points.dataUpdatedAt > 0
                        ? `读取于 ${formatDateTime(points.dataUpdatedAt)}`
                        : ''}
                </span>
            </Flex>
            {[points.error, reorder.error].some(isGatewayUpgradeError) && (
                <Alert type="info" title="请升级节点固件" role="status" showIcon />
            )}
            {points.error && !isGatewayUpgradeError(points.error) && (
                <Alert
                    type="error"
                    title="映射表读取失败"
                    description={points.error.message}
                    showIcon
                />
            )}
            {reorder.error && !isGatewayUpgradeError(reorder.error) && (
                <Alert
                    type="error"
                    showIcon
                    title="排序结果待确认"
                    description={`${reorder.error.message}；请读取当前配置确认映射后重试。`}
                />
            )}
            {points.isPending && node.status.online && query.isSuccess ? (
                <Skeleton active />
            ) : registerGroups.length === 0 ? (
                <Empty
                    description={
                        node.status.online && query.isSuccess
                            ? '节点尚未收到当前平台的点位配置'
                            : '读取节点后查看映射表'
                    }
                />
            ) : (
                registerGroups.map((group) => (
                    <section key={group.key} aria-label={group.label} className="min-w-0">
                        <Flex align="center" gap={8} className="mb-2">
                            <Tag color={group.color}>{group.label}</Tag>
                            <span>{group.rows.length} 个点位</span>
                        </Flex>
                        <SortableGroupList<GatewaySortRow>
                            items={group.rows}
                            disabled={
                                !canSort ||
                                group.key === 'unmapped' ||
                                group.rows.filter(gatewayPointSortable).length < 2
                            }
                            onReorder={(next) => savePointOrder(group.key, next)}
                            table={{
                                size: 'small',
                                tableLayout: 'auto',
                                className: '[&_.ant-table-cell]:whitespace-nowrap',
                                loading: points.isFetching || reorder.isPending,
                                columns,
                                sticky: detailTableSticky,
                                scroll: { x: 'max-content' },
                                pagination: false,
                            }}
                        />
                    </section>
                ))
            )}
            <FormModal
                open={open}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                title="Modbus 网关配置"
                onCancel={() => {
                    if (!save.isPending) setOpen(false);
                }}
                onOk={() => form.submit()}
                confirmLoading={save.isPending}
                okButtonProps={{
                    disabled:
                        !canEdit || needsConfigUpgrade || !node.status.online || query.isError,
                }}
                okText="保存并下发"
                cancelButtonProps={{ disabled: save.isPending }}
                closable={!save.isPending}
                mask={{ closable: !save.isPending }}
            >
                <Form
                    form={form}
                    layout="vertical"
                    initialValues={{ unitId: 1 }}
                    disabled={
                        save.isPending ||
                        !canEdit ||
                        needsConfigUpgrade ||
                        !node.status.online ||
                        query.isError
                    }
                    onFinish={(values) => {
                        if (!canEdit || needsConfigUpgrade || !node.status.online || query.isError)
                            return;
                        const parsed = modbusGatewaySchema.safeParse(values);
                        if (!parsed.success) {
                            form.setFields(
                                parsed.error.issues.map((issue) => ({
                                    name: issue.path[0] as keyof Edge.ModbusGateway,
                                    errors: [issue.message],
                                }))
                            );
                            return;
                        }
                        save.mutate(parsed.data, { onSuccess: () => setOpen(false) });
                    }}
                >
                    {needsConfigUpgrade && (
                        <Alert
                            className="mb-3"
                            type="info"
                            title="请升级节点固件"
                            role="status"
                            showIcon
                        />
                    )}
                    {save.error && !isGatewayUpgradeError(save.error) && (
                        <Alert
                            className="mb-3"
                            type="error"
                            title="网关配置未应用"
                            description={save.error.message}
                            showIcon
                        />
                    )}
                    <Form.Item name="enabled" label="启用 Modbus TCP 网关" valuePropName="checked">
                        <Switch />
                    </Form.Item>
                    <Form.Item
                        name="interfaceName"
                        label="监听接口"
                        rules={[
                            { required: true, message: '请选择监听接口' },
                            {
                                validator: (_, value) =>
                                    options.some((item) => item.value === value)
                                        ? Promise.resolve()
                                        : Promise.reject(new Error('请选择节点已有的逻辑接口')),
                            },
                        ]}
                    >
                        <Select options={options} showSearch={{ optionFilterProp: 'label' }} />
                    </Form.Item>
                    <Form.Item
                        name="port"
                        label="监听端口"
                        rules={[
                            { required: true, message: '请输入监听端口' },
                            {
                                type: 'integer',
                                min: 1,
                                max: 65535,
                                message: '端口必须在 1–65535 之间',
                            },
                        ]}
                    >
                        <InputNumber min={1} max={65535} precision={0} className="w-full" />
                    </Form.Item>
                    <Form.Item
                        name="unitId"
                        label="从站 ID"
                        rules={[
                            { required: true, message: '请输入从站 ID' },
                            {
                                type: 'integer',
                                min: 1,
                                max: 247,
                                message: '从站 ID 必须在 1–247 之间',
                            },
                        ]}
                    >
                        <InputNumber
                            min={1}
                            max={247}
                            step={1}
                            inputMode="numeric"
                            className="w-full"
                        />
                    </Form.Item>
                    <Alert type="warning" title="修改配置会断开现有连接" showIcon />
                </Form>
            </FormModal>
        </div>
    );
}
