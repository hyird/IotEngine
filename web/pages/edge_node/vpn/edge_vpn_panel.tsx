import { Button } from '@heroui/react/button';
import { RefreshCw, Server } from 'lucide-react';
import { useContext, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { LiveQueryError } from '@/components/live_query_error';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { EmptyState, Notice, Skeleton } from '@/components/ui/feedback';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { DetailsList } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { usePermissions } from '@/hooks/use_permission';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge, EdgeVpn } from '../edge_node.types';
import {
    useEdgeVpn,
    useEdgeVpnPeerCreate,
    useEdgeVpnPeerRevoke,
    useEdgeVpnPeerSync,
    useEdgeVpnRouteUpdate,
} from './vpn.service';

const statusLabels: Record<string, { color: string; text: string }> = {
    pending: { color: 'processing', text: '等待节点上报公钥' },
    active: { color: 'success', text: '已启用' },
    revoked: { color: 'error', text: '已撤销' },
    error: { color: 'error', text: '错误' },
    disabled: { color: 'default', text: '已停用' },
};

function vpnStatusTag(status: string) {
    const item = statusLabels[status] ?? { color: 'default', text: status || '-' };
    return <StatusChip color={item.color}>{item.text}</StatusChip>;
}

function peerName(node: Edge.Node) {
    return `${node.name || node.hostname || node.imei} VPN`;
}

type RouteFormValues = Pick<EdgeVpn.RouteDto, 'virtualCidr'>;
const VPN_MODAL_Z_INDEX = 1100;

export function EdgeVpnPanel({ node, enabled = true }: { node: Edge.Node; enabled?: boolean }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { has } = usePermissions();
    const canQuery = has('iot:vpn:query');
    const canAdd = has('iot:vpn:add');
    const canEdit = has('iot:vpn:edit');
    const canRevoke = has('iot:vpn:revoke');
    const dataQuery = useEdgeVpn(node.id, canQuery && enabled);
    const data = dataQuery.data;
    const peer = data?.peers.find((item) => item.peerType === 'edge' && item.status !== 'revoked');
    const network = data?.networks[0];
    const [routeOpen, setRouteOpen] = useState(false);
    const [editingRoute, setEditingRoute] = useState<EdgeVpn.Route | undefined>();
    const [routeForm] = useForm<RouteFormValues>();
    const peerCreate = useEdgeVpnPeerCreate();
    const peerSync = useEdgeVpnPeerSync();
    const peerRevoke = useEdgeVpnPeerRevoke();
    const routeUpdate = useEdgeVpnRouteUpdate();
    const bridgeNetworks = node.networks?.filter(
        (item) => item.bridge && item.ipv4 && item.prefixLength >= 1 && item.prefixLength <= 30
    );
    const prevRouteOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevRouteOpenRef.current;
        prevRouteOpenRef.current = routeOpen;
        if (!routeOpen || wasOpen) return;
        routeForm.resetFields();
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
                    <div className="inline-flex items-center">
                        {canEdit && (
                            <Button
                                className="text-accent"
                                variant="ghost"
                                size="sm"
                                onPress={() => {
                                    setEditingRoute(item);
                                    setRouteOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                    </div>
                ),
            },
        ],
        [canEdit]
    );
    if (!canQuery) {
        return <Notice type="warning" showIcon title="您没有 VPN 查询权限" />;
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
                <Notice
                    type="warning"
                    showIcon
                    title="当前节点未上报 WireGuard 能力"
                    description="请将节点代理升级到支持 VPN 的版本；旧节点仍可正常使用其他功能。"
                />
            )}
            {supportsVpn && !hasBridgeNetwork && (
                <Notice
                    type="warning"
                    showIcon
                    title="当前节点没有可映射的桥接 LAN"
                    description="请先让 EdgeNode 上报桥接网段，VPN 会根据该网段自动生成等长的虚拟映射。"
                />
            )}
            <LiveQueryError
                error={dataQuery.error ?? dataQuery.connectionError}
                retry={dataQuery.refetch}
                loading={dataQuery.isFetching}
            />
            <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="flex items-center gap-1.5">
                    <div className="font-medium text-foreground">节点 VPN 能力 · iot-server</div>
                    <HelpTip title="使用 iot-server 的 WireGuard Server。真实 LAN、桥接接口和掩码由节点上报；开启能力后预先分配节点地址和虚拟网段；客户端开启 VPN 并选中该节点时才启动隧道，最后一个客户端停止使用后关闭隧道并保留分配结果。" />
                </div>
                <div className="inline-flex flex-wrap items-center gap-2">
                    <Button
                        variant="outline"
                        isPending={dataQuery.isFetching}
                        onPress={() => void dataQuery.refetch()}
                    >
                        <RefreshCw size="1em" />
                        刷新
                    </Button>
                    {!peer && canAdd && (
                        <Button
                            isPending={peerCreate.isPending}
                            isDisabled={!supportsVpn || !data?.networks.length || !hasBridgeNetwork}
                            onPress={() =>
                                peerCreate.mutate({
                                    peerType: 'edge',
                                    edgeNodeId: node.id,
                                    name: peerName(node),
                                })
                            }
                        >
                            <Server size="1em" />
                            开启 VPN 能力
                        </Button>
                    )}
                </div>
            </div>

            {dataQuery.isLoading ? (
                <Skeleton paragraph={{ rows: 4 }} />
            ) : !data?.networks.length ? (
                <EmptyState description="默认 iot-server VPN 网络尚未就绪" />
            ) : (
                <>
                    <DetailsList
                        bordered
                        column={{ xs: 1, sm: 2, lg: 4 }}
                        items={[
                            { key: 'network', label: 'VPN 网络', children: network?.name ?? '-' },
                            {
                                key: 'overlay',
                                label: 'Overlay',
                                children: (
                                    <span className="tabular-nums">
                                        {network?.overlayCidr ?? '-'}
                                    </span>
                                ),
                            },
                            {
                                key: 'ipv4',
                                label: '节点地址',
                                children: (
                                    <span className="tabular-nums">
                                        {peer?.assignedIpv4 ?? '-'}
                                    </span>
                                ),
                            },
                            {
                                key: 'capability',
                                label: 'VPN 能力',
                                children: peer ? (
                                    <StatusChip color="green">已开启</StatusChip>
                                ) : (
                                    <StatusChip>未开启</StatusChip>
                                ),
                            },
                            {
                                key: 'status',
                                label: 'Peer 配置状态',
                                children: peer ? vpnStatusTag(peer.status) : '-',
                            },
                            {
                                key: 'versions',
                                label: 'Agent / WireGuard',
                                span: 2,
                                children: `${node.capability.vpn?.agentVersion || '-'} / ${node.capability.vpn?.wireguardVersion || '-'}`,
                            },
                            {
                                key: 'revision',
                                label: '配置版本',
                                children: (
                                    <span className="tabular-nums">
                                        {peer?.configRevision ?? '-'}
                                    </span>
                                ),
                            },
                            {
                                key: 'publicKey',
                                label: '公钥',
                                children: (
                                    <span className="break-all font-mono text-xs">
                                        {node.capability.vpn?.publicKey || peer?.publicKey || '-'}
                                    </span>
                                ),
                            },
                        ]}
                    />

                    {peer && (
                        <div className="flex flex-wrap justify-end gap-2">
                            {canEdit && (
                                <Button
                                    variant="outline"
                                    isPending={peerSync.isPending}
                                    onPress={() => peerSync.mutate(peer.id)}
                                >
                                    <RefreshCw size="1em" />
                                    重新下发配置
                                </Button>
                            )}
                            {canRevoke && peer.status !== 'revoked' && (
                                <ConfirmAction
                                    title="确认关闭当前节点的 VPN 能力吗？"
                                    description="关闭后客户端无法使用该节点，当前 Peer 和地址分配将被撤销。"
                                    onConfirm={() => peerRevoke.mutate(peer.id)}
                                >
                                    <Button variant="danger-soft" isPending={peerRevoke.isPending}>
                                        关闭 VPN 能力
                                    </Button>
                                </ConfirmAction>
                            )}
                        </div>
                    )}

                    <div className="flex items-center justify-between gap-3">
                        <span className="text-sm font-medium text-foreground">LAN 路由映射</span>
                    </div>
                    <DataTable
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
                afterClose={() => {
                    routeForm.resetFields();
                    setEditingRoute(undefined);
                }}
                onOk={() => routeForm.submit()}
                confirmLoading={routeUpdate.isPending}
                destroyOnHidden
                zIndex={VPN_MODAL_Z_INDEX}
            >
                <Form
                    form={routeForm}
                    onFinish={(values) => {
                        if (!editingRoute) return;
                        routeUpdate.mutate(
                            { id: editingRoute.id, data: values },
                            { onSuccess: closeRoute }
                        );
                    }}
                >
                    <DetailsList
                        bordered
                        column={1}
                        className="mb-4"
                        items={[
                            {
                                key: 'lanInterface',
                                label: '桥接接口',
                                children: editingRoute?.lanInterface ?? '-',
                            },
                            {
                                key: 'targetCidr',
                                label: '真实 LAN',
                                children: (
                                    <span className="tabular-nums">
                                        {editingRoute?.targetCidr ?? '-'}
                                    </span>
                                ),
                            },
                            { key: 'mode', label: '模式', children: 'NAT（自动）' },
                        ]}
                    />
                    <Field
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
                    </Field>
                </Form>
            </FormModal>
        </div>
    );
}
