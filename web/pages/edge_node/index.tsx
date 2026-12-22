import { Button } from '@heroui/react/button';
import { Download, RefreshCw } from 'lucide-react';
import type { CSSProperties, ReactNode } from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { GroupTreePanel } from '@/components/group_tree_panel';
import { HelpTip } from '@/components/help_tip';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { EmptyState, Result, Skeleton } from '@/components/ui/feedback';
import { SearchInput } from '@/components/ui/input';
import { Tooltip } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { usePermissions } from '@/hooks/use_permission';
import { GroupNodeModal, RenameNodeModal } from './components/edge_action_modals';
import { EdgeNodeCard, EdgeNodeGrid } from './components/edge_node_grid';
import { SerialDebugModal } from './debug/serial_debug_modal';
import type { SerialTarget } from './debug/serial_ports';
import { TerminalModal } from './debug/terminal_modal';
import { EdgeDetailDrawer } from './detail/edge_detail_drawer';
import { useActionTarget } from './detail/use_action_target';
import { useFetchEdgeConfiguration } from './edge_node.service';
import type { Edge } from './edge_node.types';
import { FirmwareUpgradeModal } from './firmware/firmware_modal';
import { useEdgeNodeOrder } from './hooks/use_edge_node_order';
import { buildEdgeNodeGroupView, toGroupFormValues } from './inventory/group_view';
import {
    useEdgeGroupDelete,
    useEdgeGroupSave,
    useEdgeGroupTree,
    useEdgeInventory,
    windowsClientDownloadUrl,
} from './inventory/inventory.service';
import { useMobileOperatorName } from './network/network.service';
import { NetworkInterfaceModal } from './network/network_interface_modal';

const EDGE_CARD_GRID_CLASS =
    'grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';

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

    const rename = useActionTarget();
    const group = useActionTarget();
    const network = useActionTarget();
    const firmware = useActionTarget();
    const terminal = useActionTarget();
    const serial = useActionTarget<SerialTarget>();

    const {
        data,
        isLoading,
        isFetching,
        refetch,
        error: inventoryError,
        connectionError: inventoryConnectionError,
    } = useEdgeInventory(canQuery);
    const { data: edgeGroups = EMPTY_GROUPS, isLoading: groupsLoading } =
        useEdgeGroupTree(canQuery);
    const groupSave = useEdgeGroupSave();
    const groupDelete = useEdgeGroupDelete();
    const { orderedNodes, reorder, disabled } = useEdgeNodeOrder(
        data ?? EMPTY_NODES,
        canEdit && !keyword.trim() && !searchText.trim() && !status
    );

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
        network.show(current);
    };
    const renderNodeCards = (items: Edge.Node[]) => (
        <EdgeNodeGrid nodes={items} disabled={disabled} onReorder={(ids) => reorder(items, ids)}>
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
            <div className="inline-flex flex-wrap items-center gap-1.5">
                <StatusChip color="blue">{stats.total} 个</StatusChip>
                {stats.online > 0 && <StatusChip color="green">{stats.online} 在线</StatusChip>}
                {stats.offline > 0 && <StatusChip color="red">{stats.offline} 离线</StatusChip>}
            </div>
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
                className="rounded-xl border border-separator bg-surface-secondary/70 p-2.5 [margin-left:var(--group-depth-offset)]"
                style={
                    {
                        '--group-depth-offset': depth > 0 ? `${depth * 12}px` : '0px',
                    } as CSSProperties
                }
            >
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="text-sm font-semibold text-foreground">{group.name}</div>
                    {renderSectionStats(direct, stats)}
                </div>
                {direct.length > 0 && renderNodeCards(direct)}
                {children.length > 0 && (
                    <div className="flex flex-col gap-2 mt-2.5 w-full">
                        {children.map((child) => renderGroupSection(child, depth + 1))}
                    </div>
                )}
            </section>
        );
    };

    const renderUngroupedSection = (items: Edge.Node[]) =>
        items.length > 0 && (
            <section className="rounded-xl border border-separator bg-surface-secondary/70 p-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-1.5">
                        <div className="text-sm font-semibold text-foreground">未分组</div>
                        <HelpTip title="没有绑定节点分组的卡片会统一在这里展示" />
                    </div>
                    {renderSectionStats(items)}
                </div>
                {renderNodeCards(items)}
            </section>
        );

    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <h3 className="m-0 text-base font-medium">边缘节点</h3>
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <a
                            className="inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 border border-border bg-surface hover:bg-default"
                            href={windowsClientDownloadUrl}
                            download
                        >
                            <Download size="1em" />
                            下载 Windows 客户端
                        </a>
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
                        <SearchInput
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
                                isIconOnly
                                variant="outline"
                                isPending={isFetching}
                                onPress={() => void refetch()}
                            >
                                <RefreshCw size="1em" />
                            </Button>
                        </Tooltip>
                    </div>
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
                            <div key={key} className="rounded-lg bg-surface px-3.5 py-3">
                                <Skeleton paragraph={{ rows: 4 }} />
                            </div>
                        ))}
                    </div>
                ) : nodes.length === 0 ? (
                    <div className="py-16">
                        <EmptyState
                            description={keyword ? '未找到匹配的边缘节点' : '暂无边缘节点'}
                        />
                    </div>
                ) : (
                    <div className="flex flex-col gap-2 w-full">
                        {groupView.roots.length > 0 ? (
                            <>
                                {groupView.roots.map((group) => renderGroupSection(group))}
                                {selectedGroupId === null &&
                                    renderUngroupedSection(groupView.ungrouped)}
                            </>
                        ) : selectedGroupId === 'ungrouped' ? (
                            renderUngroupedSection(nodes)
                        ) : (
                            <section className="rounded-xl border border-separator bg-surface-secondary/70 p-2.5">
                                <div className="flex flex-wrap items-center justify-between gap-2">
                                    <div className="text-sm font-semibold text-foreground">
                                        全部节点
                                    </div>
                                    {renderSectionStats(nodes)}
                                </div>
                                {renderNodeCards(nodes)}
                            </section>
                        )}
                    </div>
                )}
            </div>

            <EdgeDetailDrawer
                selectedId={selectedId}
                inventoryConnectionError={inventoryConnectionError}
                refetchInventory={refetch}
                operatorName={operatorName}
                onClose={() => setSelectedId(undefined)}
                onRename={rename.show}
                onGroup={group.show}
                onNetworkManager={showNetworkManager}
                onFirmware={firmware.show}
                onTerminal={terminal.show}
                onSerialDebug={serial.show}
            />
            <NetworkInterfaceModal {...network.modal} node={network.target} />
            <RenameNodeModal {...rename.modal} node={rename.target} />
            <GroupNodeModal {...group.modal} node={group.target} edgeGroups={edgeGroups} />
            <FirmwareUpgradeModal {...firmware.modal} node={firmware.target} />
            <SerialDebugModal
                {...serial.modal}
                nodeId={serial.target?.nodeId ?? ''}
                path={serial.target?.path ?? ''}
                title={serial.target?.title ?? ''}
            />
            <TerminalModal {...terminal.modal} nodeId={terminal.target?.id} />
        </PageContainer>
    );
}
export default EdgeNodePage;
