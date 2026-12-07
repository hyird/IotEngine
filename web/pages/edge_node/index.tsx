import { DownloadOutlined, ReloadOutlined } from '@ant-design/icons';
import {
    App,
    Button,
    Empty,
    Flex,
    Input,
    Result,
    Select,
    Skeleton,
    Space,
    Tag,
    Tooltip,
} from 'antd';
import type { CSSProperties, ReactNode } from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { GroupTreePanel } from '@/components/group_tree_panel';
import { HelpTip } from '@/components/help_tip';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { usePermissions } from '@/hooks/use_permission';
import { useAuthStore } from '@/store/auth_store';
import {
    FirmwareUpgradeModal,
    GroupNodeModal,
    RenameNodeModal,
} from './components/edge_action_modals';
import { EDGE_CARD_GRID_CLASS, toGroupFormValues } from './components/edge_detail_context';
import { EdgeDetailDrawer } from './components/edge_detail_drawer';
import { EdgeNodeCard, EdgeNodeGrid } from './components/edge_node_grid';
import { NetworkInterfaceModal } from './components/network_interface_modal';
import { SerialDebugModal } from './components/serial_debug_modal';
import { TerminalModal } from './components/terminal_modal';
import {
    buildEdgeNodeGroupView,
    persistEdgeNodeOrder,
    sortEdgeNodes,
    useEdgeGroupDelete,
    useEdgeGroupSave,
    useEdgeGroupTree,
    useEdgeInventory,
    useFetchEdgeConfiguration,
    useMobileOperatorName,
    windowsClientDownloadUrl,
} from './edge_node.service';
import type { Edge } from './edge_node.types';

export { EdgeVpnPanel } from './components/edge_vpn_panel';
export { ManagedNetworkControls } from './components/managed_network_controls';

const EMPTY_GROUPS: Edge.GroupTreeItem[] = [];
const EMPTY_NODES: Edge.Node[] = [];

export function EdgeNodePage() {
    const { has } = usePermissions();
    const canQuery = has('iot:edge:query');
    const canEdit = has('iot:edge:edit');
    const [searchText, setSearchText] = useState('');
    const scrollContainerRef = useRef<HTMLDivElement>(null);
    const [keyword, setKeyword] = useState('');
    const [status, setStatus] = useState<Edge.EnrollmentStatus>();
    const [selectedGroupId, setSelectedGroupId] = useState<string | null>(null);
    const [selectedId, setSelectedId] = useState<string>();

    const [renamingNode, setRenamingNode] = useState<Edge.Node>();
    const [renameOpen, setRenameOpen] = useState(false);
    const [groupingNode, setGroupingNode] = useState<Edge.Node>();
    const [groupOpen, setGroupOpen] = useState(false);
    const [networkNode, setNetworkNode] = useState<Edge.Node>();
    const [networkManagerOpen, setNetworkManagerOpen] = useState(false);
    const [firmwareNode, setFirmwareNode] = useState<Edge.Node>();
    const [firmwareOpen, setFirmwareOpen] = useState(false);
    const [terminalNode, setTerminalNode] = useState<Edge.Node>();
    const [terminalOpen, setTerminalOpen] = useState(false);
    const [serialDebug, setSerialDebug] = useState<{
        nodeId: string;
        path: string;
        title: string;
    }>();
    const [serialDebugOpen, setSerialDebugOpen] = useState(false);

    const { message } = App.useApp();
    const {
        data,
        isLoading,
        isFetching,
        refetch,
        error: inventoryError,
        connectionError: inventoryConnectionError,
    } = useEdgeInventory(canQuery);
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

    useEffect(() => {
        if (!selectedId) return;
        const exists = data?.some((node) => node.id === selectedId) ?? true;
        if (!exists) setSelectedId(undefined);
    }, [data, selectedId]);

    const showDetail = useCallback((node: Edge.Node) => {
        setSelectedId(node.id);
    }, []);

    if (!canQuery) {
        return (
            <PageContainer>
                <Result status="403" title="无权限" subTitle="您没有查询边缘节点的权限" />
            </PageContainer>
        );
    }

    const showNetworkManager = async (node: Edge.Node) => {
        const current = node.networks && node.interfaces ? node : await fetchConfiguration(node.id);
        setNetworkNode(current);
        setNetworkManagerOpen(true);
    };

    const showRename = (node: Edge.Node) => {
        setRenamingNode(node);
        setRenameOpen(true);
    };

    const showGroup = (node: Edge.Node) => {
        setGroupingNode(node);
        setGroupOpen(true);
    };

    const showFirmware = (node: Edge.Node) => {
        setFirmwareNode(node);
        setFirmwareOpen(true);
    };

    const showTerminal = (node: Edge.Node) => {
        setTerminalNode(node);
        setTerminalOpen(true);
    };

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
        aggregate?: { total: number; online: number; offline: number }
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
                    <Space orientation="vertical" className="mt-2.5 w-full" size="small">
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
                error={inventoryError ?? inventoryConnectionError}
                retry={refetch}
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
                    <Space orientation="vertical" className="w-full" size="small">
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

            <EdgeDetailDrawer
                selectedId={selectedId}
                inventoryConnectionError={inventoryConnectionError}
                refetchInventory={refetch}
                operatorName={operatorName}
                onClose={() => setSelectedId(undefined)}
                onRename={showRename}
                onGroup={showGroup}
                onNetworkManager={showNetworkManager}
                onFirmware={showFirmware}
                onTerminal={showTerminal}
                onSerialDebug={(target) => {
                    setSerialDebug(target);
                    setSerialDebugOpen(true);
                }}
            />
            <NetworkInterfaceModal
                open={networkManagerOpen}
                node={networkNode}
                onClose={() => setNetworkManagerOpen(false)}
                afterClose={() => setNetworkNode(undefined)}
            />
            <RenameNodeModal
                open={renameOpen}
                node={renamingNode}
                onClose={() => setRenameOpen(false)}
                afterClose={() => setRenamingNode(undefined)}
            />
            <GroupNodeModal
                open={groupOpen}
                node={groupingNode}
                edgeGroups={edgeGroups}
                onClose={() => setGroupOpen(false)}
                afterClose={() => setGroupingNode(undefined)}
            />
            <FirmwareUpgradeModal
                open={firmwareOpen}
                node={firmwareNode}
                onClose={() => setFirmwareOpen(false)}
                afterClose={() => setFirmwareNode(undefined)}
            />
            <SerialDebugModal
                open={serialDebugOpen}
                nodeId={serialDebug?.nodeId ?? ''}
                path={serialDebug?.path ?? ''}
                title={serialDebug?.title ?? ''}
                onClose={() => setSerialDebugOpen(false)}
                afterClose={() => setSerialDebug(undefined)}
            />
            <TerminalModal
                nodeId={terminalNode?.id}
                open={terminalOpen}
                onClose={() => setTerminalOpen(false)}
                afterClose={() => setTerminalNode(undefined)}
            />
        </PageContainer>
    );
}

export default EdgeNodePage;
