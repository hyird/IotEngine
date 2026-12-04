import { EyeOutlined, HolderOutlined } from '@ant-design/icons';
import {
    closestCenter,
    DndContext,
    DragOverlay,
    type DragEndEvent,
    KeyboardSensor,
    PointerSensor,
    useSensor,
    useSensors,
} from '@dnd-kit/core';
import {
    arrayMove,
    rectSortingStrategy,
    SortableContext,
    sortableKeyboardCoordinates,
    useSortable,
} from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';
import { Button, Dropdown, Flex, Progress, Tag, Tooltip } from 'antd';
import type { ReactNode } from 'react';
import { memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { DeviceCardItem } from '@/components/device_card';
import DeviceCard from '@/components/device_card';
import { VirtualGrid } from '@/components/virtual_grid';
import { formatDateTime } from '@/utils/date_time';
import type { Edge } from '../edge_node.types';
import {
    formatBytes,
    formatConfigVersions,
    mobileState,
    statusTag,
    trafficPair,
} from './edge_detail_context';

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
export const EdgeNodeCard = memo(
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

export interface NodeGridProps {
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

export function EdgeNodeGrid({ nodes, disabled, onReorder, children }: NodeGridProps) {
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
