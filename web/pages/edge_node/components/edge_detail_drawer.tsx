import {
    ApartmentOutlined,
    CheckOutlined,
    CodeOutlined,
    DeleteOutlined,
    EditOutlined,
    GlobalOutlined,
    ReloadOutlined,
    SyncOutlined,
    UploadOutlined,
} from '@ant-design/icons';
import {
    App,
    Button,
    Descriptions,
    Drawer,
    Empty,
    Flex,
    Progress,
    Select,
    Space,
    Table,
    Tabs,
    Tag,
    Tooltip,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useEffect, useMemo, useRef, useState } from 'react';
import { HelpTip } from '@/components/help_tip';
import { LiveQueryError } from '@/components/live_query_error';
import { usePermissions } from '@/hooks/use_permission';
import { formatDateTime } from '@/utils/date_time';
import {
    normalizeReportedNetwork,
    physicalNetworkInterfaces,
    useDeviceConfigSyncMutation,
    useEdgeDeleteMutation,
    useEdgeDetail,
    useEdgeLogs,
    useEnrollmentMutation,
    useSetEdgeLogLevel,
} from '../edge_node.service';
import type { Edge } from '../edge_node.types';
import { DtuPanel } from './dtu_panel';
import {
    dhcpServerColumn,
    EDGE_ACTION_MODAL_Z_INDEX,
    EDGE_DETAIL_DRAWER_Z_INDEX,
    EdgeDetailTableStickyContext,
    formatBytes,
    formatConfigVersions,
    logLevelTag,
    mobileState,
    simStateText,
    statusTag,
    trafficPair,
    validConfigTimestamp,
} from './edge_detail_context';
import { EdgeVpnPanel } from './edge_vpn_panel';
import { ModbusGatewayPanel } from './modbus_gateway_panel';
import { NodeIoTab } from './node_io_tab';

export function EdgeDetailDrawer({
    selectedId,
    inventoryConnectionError,
    refetchInventory,
    operatorName,
    onClose,
    onRename,
    onGroup,
    onNetworkManager,
    onFirmware,
    onTerminal,
    onSerialDebug,
}: {
    selectedId?: string;
    inventoryConnectionError?: Error | null;
    refetchInventory: () => Promise<unknown>;
    operatorName: (value: string) => string;
    onClose: () => void;
    onRename: (node: Edge.Node) => void;
    onGroup: (node: Edge.Node) => void;
    onNetworkManager: (node: Edge.Node) => void;
    onFirmware: (node: Edge.Node) => void;
    onTerminal: (node: Edge.Node) => void;
    onSerialDebug: (target: { nodeId: string; path: string; title: string }) => void;
}) {
    const { modal } = App.useApp();
    const { has } = usePermissions();
    const canEdit = has('iot:edge:edit');
    const canConfig = has('iot:edge:config');
    const canFirmware = has('iot:edge:firmware');
    const canTerminal = has('iot:edge:terminal');

    const [detailDrawerSize, setDetailDrawerSize] = useState(
        'clamp(min(640px, 100vw), 960px, 100vw)'
    );
    const [detailTab, setDetailTab] = useState('networks');
    const [logLevel, setLogLevel] = useState<Edge.LogLevel>();
    const [nodeLogLevel, setNodeLogLevel] = useState<Edge.LogSetting>();
    const pendingLogLevelRef = useRef<{
        nodeId: string;
        previous?: Edge.LogSetting;
        target: Edge.LogSetting;
    } | null>(null);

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

    const {
        data: detail,
        isLoading: detailLoading,
        error: detailError,
        connectionError: detailConnectionError,
        refetch: retryDetail,
    } = useEdgeDetail(selectedId);
    const logsQuery = useMemo<Edge.LogsQuery>(() => ({ limit: 48, level: logLevel }), [logLevel]);
    const {
        data: eventLogs,
        isFetching: eventLogsLoading,
        refetch: refreshEventLogs,
        error: eventLogsError,
        connectionError: eventLogsConnectionError,
    } = useEdgeLogs(
        selectedId,
        logsQuery,
        Boolean(
            selectedId && detailTab === 'events' && detail?.status.online && detail.capability.logs
        )
    );

    const enrollment = useEnrollmentMutation();
    const edgeDelete = useEdgeDeleteMutation();
    const deviceConfigSync = useDeviceConfigSyncMutation();
    const logLevelControl = useSetEdgeLogLevel();

    useEffect(() => {
        if (!selectedId) {
            pendingLogLevelRef.current = null;
            return;
        }
        setDetailTab('networks');
        setLogLevel(undefined);
    }, [selectedId]);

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
                    onClose();
                }),
        });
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
                                onSerialDebug({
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

    const liveError =
        detailError ??
        detailConnectionError ??
        (detailTab === 'events' ? (eventLogsError ?? eventLogsConnectionError) : null) ??
        inventoryConnectionError;

    return (
        <Drawer
            open={Boolean(selectedId)}
            zIndex={EDGE_DETAIL_DRAWER_Z_INDEX}
            onClose={onClose}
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
                                <Button icon={<EditOutlined />} onClick={() => onRename(detail)}>
                                    修改名称
                                </Button>
                                <Button
                                    icon={<ApartmentOutlined />}
                                    onClick={() => onGroup(detail)}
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
                                            onClick={() => onTerminal(detail)}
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
                            loading={enrollment.isPending && enrollment.variables?.id === detail.id}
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
                    const percent = Math.min(100, Math.max(0, (size / window.innerWidth) * 100));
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
                error={liveError}
                retry={
                    detailError || detailConnectionError
                        ? retryDetail
                        : detailTab === 'events' && (eventLogsError || eventLogsConnectionError)
                          ? refreshEventLogs
                          : refetchInventory
                }
                loading={detailLoading}
            />
            {detail && (
                <EdgeDetailTableStickyContext value={detailTableSticky}>
                    <div ref={detailContentRef} className="flex min-h-0 min-w-0 flex-1 flex-col">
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
                                items={[
                                    {
                                        key: 'imei',
                                        label: 'IMEI',
                                        children: (
                                            <span className="tabular-nums">{detail.imei}</span>
                                        ),
                                    },
                                    {
                                        key: 'iccid',
                                        label: 'ICCID',
                                        children: (
                                            <span className="break-all font-mono">
                                                {detail.mobile.iccid || '-'}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'status',
                                        label: '状态',
                                        children: (
                                            <>
                                                {statusTag(detail.enrollmentStatus)}{' '}
                                                {detail.status.online ? (
                                                    <Tag color="success">在线</Tag>
                                                ) : (
                                                    <Tag>离线</Tag>
                                                )}
                                            </>
                                        ),
                                    },
                                    { key: 'model', label: '型号', children: detail.model || '-' },
                                    {
                                        key: 'softwareVersion',
                                        label: '软件版本',
                                        children: detail.softwareVersion || '-',
                                    },
                                    {
                                        key: 'architecture',
                                        label: '架构',
                                        children: detail.architecture || '-',
                                    },
                                    {
                                        key: 'openwrt',
                                        label: 'OpenWrt',
                                        children: detail.openwrtRelease || '-',
                                    },
                                    {
                                        key: 'outbox',
                                        label: '待上报队列',
                                        children: (
                                            <span className="tabular-nums">
                                                {detail.status.outbox.records} 条 /{' '}
                                                {formatBytes(detail.status.outbox.bytes)}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'dailyTraffic',
                                        label: '今日流量',
                                        children: (
                                            <span className="tabular-nums">
                                                {trafficPair(detail.status.tcpTraffic, 'daily')}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'monthlyTraffic',
                                        label: '本月流量',
                                        children: (
                                            <span className="tabular-nums">
                                                {trafficPair(detail.status.tcpTraffic, 'monthly')}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'dailyVpn',
                                        label: '今日 VPN',
                                        children: (
                                            <span className="tabular-nums">
                                                {trafficPair(detail.status.vpnTraffic, 'daily')}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'monthlyVpn',
                                        label: '本月 VPN',
                                        children: (
                                            <span className="tabular-nums">
                                                {trafficPair(detail.status.vpnTraffic, 'monthly')}
                                            </span>
                                        ),
                                    },
                                    {
                                        key: 'ttyd',
                                        label: 'ttyd',
                                        children: detail.capability.terminal ? (
                                            <Tag color="success">已检测</Tag>
                                        ) : (
                                            <Tag>未安装</Tag>
                                        ),
                                    },
                                    {
                                        key: 'lastSeen',
                                        label: '最近上报',
                                        children: (
                                            <span className="tabular-nums">
                                                {formatDateTime(detail.status.lastSeenAt)}
                                            </span>
                                        ),
                                    },
                                ]}
                            />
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
                                                      nodeId={detail.id}
                                                      enabled={detailTab === 'io'}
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
                                                                detail.capability.networkConfig &&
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
                                                                        void onNetworkManager(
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
                                            <DtuPanel node={detail} enabled={detailTab === 'dtu'} />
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
                                                                deviceConfigSync.mutate(detail.id)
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
                                                items={[
                                                    {
                                                        key: 'state',
                                                        label: '状态',
                                                        children: statusTag(
                                                            detail.status.config.state
                                                        ),
                                                    },
                                                    {
                                                        key: 'versions',
                                                        label: '配置版本',
                                                        children: (
                                                            <span className="tabular-nums">
                                                                {formatConfigVersions(
                                                                    detail.status.config
                                                                        .activeVersion,
                                                                    detail.status.config
                                                                        .desiredVersion
                                                                )}
                                                            </span>
                                                        ),
                                                    },
                                                    {
                                                        key: 'activeVersion',
                                                        label: '节点已应用版本',
                                                        children: (
                                                            <span className="tabular-nums">
                                                                {validConfigTimestamp(
                                                                    detail.status.config
                                                                        .activeVersion
                                                                )
                                                                    ? detail.status.config
                                                                          .activeVersion
                                                                    : '-'}
                                                            </span>
                                                        ),
                                                    },
                                                    {
                                                        key: 'desiredVersion',
                                                        label: '平台目标版本',
                                                        children: (
                                                            <span className="tabular-nums">
                                                                {validConfigTimestamp(
                                                                    detail.status.config
                                                                        .desiredVersion
                                                                )
                                                                    ? detail.status.config
                                                                          .desiredVersion
                                                                    : '-'}
                                                            </span>
                                                        ),
                                                    },
                                                    {
                                                        key: 'message',
                                                        label: '结果',
                                                        span: 2,
                                                        children:
                                                            detail.status.config.message || '-',
                                                    },
                                                ]}
                                            />
                                        </>
                                    ),
                                },
                                {
                                    key: 'mobile',
                                    label: '移动网络',
                                    children: (
                                        <Descriptions
                                            bordered
                                            size="small"
                                            column={{ xs: 1, sm: 2 }}
                                            items={[
                                                {
                                                    key: 'state',
                                                    label: '4G 状态',
                                                    children: mobileState(detail),
                                                },
                                                {
                                                    key: 'sim',
                                                    label: 'SIM 状态',
                                                    children: simStateText(detail.mobile.simState),
                                                },
                                                {
                                                    key: 'iccid',
                                                    label: 'ICCID',
                                                    span: 2,
                                                    children: (
                                                        <span className="break-all font-mono">
                                                            {detail.mobile.iccid || '-'}
                                                        </span>
                                                    ),
                                                },
                                                {
                                                    key: 'operator',
                                                    label: '运营商',
                                                    children:
                                                        operatorName(detail.mobile.operator) || '-',
                                                },
                                                {
                                                    key: 'signal',
                                                    label: '信号',
                                                    children: (
                                                        <span className="tabular-nums">
                                                            {detail.mobile.available
                                                                ? `${detail.mobile.signal.percent}%${
                                                                      detail.mobile.signal
                                                                          .rssiDbm !== -1
                                                                          ? ` · ${detail.mobile.signal.rssiDbm} dBm`
                                                                          : ''
                                                                  }`
                                                                : '-'}
                                                        </span>
                                                    ),
                                                },
                                                {
                                                    key: 'apn',
                                                    label: 'APN',
                                                    children: detail.mobile.apn || '-',
                                                },
                                                {
                                                    key: 'registered',
                                                    label: '网络注册',
                                                    children: detail.mobile.registered
                                                        ? '已注册'
                                                        : '未注册',
                                                },
                                                {
                                                    key: 'ipv4',
                                                    label: 'IPv4',
                                                    children: (
                                                        <span className="tabular-nums">
                                                            {detail.mobile.ipv4 || '-'}
                                                        </span>
                                                    ),
                                                },
                                            ]}
                                        />
                                    ),
                                },
                                {
                                    key: 'vpn',
                                    label: 'VPN',
                                    children: (
                                        <EdgeVpnPanel node={detail} enabled={detailTab === 'vpn'} />
                                    ),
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
                                                            onClick={() => onFirmware(detail)}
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
                                                items={[
                                                    {
                                                        key: 'currentVersion',
                                                        label: '当前版本',
                                                        children: detail.softwareVersion || '-',
                                                    },
                                                    {
                                                        key: 'upgradeState',
                                                        label: '升级状态',
                                                        children: detail.firmware.state
                                                            ? statusTag(detail.firmware.state)
                                                            : '-',
                                                    },
                                                    {
                                                        key: 'progress',
                                                        label: '当前进度',
                                                        span: 2,
                                                        children:
                                                            detail.firmware.state === 'accepted' ||
                                                            detail.firmware.state === 'running' ? (
                                                                <Progress
                                                                    percent={
                                                                        detail.firmware
                                                                            .progressPercent
                                                                    }
                                                                    size="small"
                                                                    status="active"
                                                                    format={(percent) =>
                                                                        `${percent ?? 0}% · ${formatBytes(detail.firmware.downloadedBytes)} / ${formatBytes(detail.firmware.totalBytes)}`
                                                                    }
                                                                />
                                                            ) : (
                                                                detail.firmware.message || '-'
                                                            ),
                                                    },
                                                ]}
                                            />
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
                                                                        detail.status.log?.level,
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
                                                                                detail.status.log
                                                                                    ?.level
                                                                            );
                                                                        },
                                                                    }
                                                                );
                                                        }}
                                                        options={[
                                                            { value: 'silent', label: 'SILENT' },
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
    );
}
