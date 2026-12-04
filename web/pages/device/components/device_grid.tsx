import {
    DeleteOutlined,
    EditOutlined,
    HistoryOutlined,
    HolderOutlined,
    SendOutlined,
    ShareAltOutlined,
} from '@ant-design/icons';
import {
    closestCenter,
    DndContext,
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
import { Button, Flex, Popover, Space, Tag, Tooltip } from 'antd';
import type { CSSProperties, ReactNode } from 'react';
import { memo, useCallback, useEffect, useMemo, useRef } from 'react';
import type { DeviceCardItem } from '@/components/device_card';
import DeviceCard from '@/components/device_card';
import { PacketDebugPanel } from '@/components/packet_debug_panel';
import { VirtualGrid } from '@/components/virtual_grid';
import { formatDateTime } from '@/utils/date_time';
import type { Link } from '../../link/link.types';
import {
    getDeviceCardElements,
    getExternalIoDerivedStart,
    isDeviceOnline,
    useDeviceDebug,
} from '../device.service';
import type { Device, EdgeStatus } from '../device.types';
import { CommandPopover } from './command_popover';

export const DEVICE_CARD_GRID_CLASS =
    'grid grid-cols-1 items-stretch gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';
const EMPTY_COMMAND_OPERATIONS: Device.CommandOperation[] = [];
const DEVICE_CARD_ACTION_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded text-slate-500 hover:!bg-slate-100 hover:!text-slate-900';
const DEVICE_CARD_DANGER_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded hover:!bg-red-50';
const WIDE_DEVICE_CARD_ITEM_COUNT = 20;
const DEVICE_GRID_GAP = 8;
const DEVICE_CARD_MIN_WIDTH = 240;
const DEVICE_MAX_COLUMNS = 5;
const DEVICE_SORTABLE_LIMIT = 120;

const formatElementDisplay = (element: Device.Element): { value: string; unit?: string } => {
    if (element.value === null || element.value === undefined || element.value === '') {
        return { value: '-' };
    }
    if (element.dictConfig?.mapType === 'VALUE') {
        const mapped = element.dictConfig.items.find(
            (item) => item.key === String(element.value)
        )?.label;
        if (mapped) return { value: mapped };
    }
    const numeric = Number(element.value);
    const value =
        !Number.isNaN(numeric) && element.decimals !== undefined && element.decimals >= 0
            ? numeric.toFixed(element.decimals)
            : String(element.value);
    return { value, unit: element.unit || undefined };
};

const buildCardItems = (device: Device.Overview): DeviceCardItem[] => {
    if (device.elements?.length) {
        const elements = getDeviceCardElements(device);
        const derivedStart = getExternalIoDerivedStart(device, elements);
        return elements.map((element, index) => {
            const display = formatElementDisplay(element);
            return {
                key: index,
                label: element.name,
                children: display.value,
                unit: display.unit,
                group: element.group,
                startNewRow: index === derivedStart,
            };
        });
    }
    const count = device.element_count ?? 0;
    return count > 0 ? [{ key: 'elements', label: '采集要素', children: `${count} 个` }] : [];
};

const getDeviceDisplayElementCount = (device: Device.Overview) =>
    device.cardPointIds?.length ?? device.element_count ?? device.elements?.length ?? 0;
const edgeNodeLabel = (device: Device.Overview) =>
    device.edge_node_name || device.edge_node_imei || device.edge_node_id || '未绑定节点';
const edgeEndpointLabel = (device: Device.Overview) => {
    if (device.edge_transport === 'io') return '外部 IO';
    if (device.edge_transport === 'serial') {
        const port = device.edge_interface?.replace(/^\/dev\//, '') || '-';
        const baud = device.serial_baud_rate ?? 9600;
        const dataBits = device.serial_data_bits ?? 8;
        const stopBits = device.serial_stop_bits ?? 1;
        const parity =
            device.serial_parity === 'even' ? 'E' : device.serial_parity === 'odd' ? 'O' : 'N';
        return `串口/${port}·${baud}·${dataBits}${parity}${stopBits}`;
    }
    if (device.edge_transport === 'tcp') {
        const mode =
            device.edge_mode === 'TCP Client'
                ? 'TCPC'
                : device.edge_mode === 'TCP Server'
                  ? 'TCPS'
                  : device.edge_mode || 'TCP';
        const address =
            device.edge_ip && device.edge_port ? `${device.edge_ip}:${device.edge_port}` : '-';
        return `网口/${mode}·${address}`;
    }
    return '边缘链路未配置';
};

type TcpRuntimeStatus = EdgeStatus | Link.Runtime;
const tcpRuntimeStatus = (
    device: Device.Overview,
    link?: Link.Item
): TcpRuntimeStatus | undefined => {
    if (device.edge_node_id) return device.edgeStatus;
    if (device.link_mode === 'TCP Server' && device.connected !== undefined) {
        return {
            reason: link?.runtime?.error || link?.runtime?.reason,
            lastActivityAt: link?.runtime?.lastActivityAt,
            state: device.connected ? 'connected' : 'disconnected',
        };
    }
    if (device.target_id) {
        const target = link?.endpoint.targets.find((item) => item.id === device.target_id);
        if (target?.runtime) return target.runtime;
    }
    if (link?.runtime) return link.runtime;
    if (device.connected !== undefined)
        return { state: device.connected ? 'connected' : 'disconnected' };
    return undefined;
};

const tcpStateText = (status?: TcpRuntimeStatus, mode?: string) => {
    const state = status?.state?.trim();
    const clientCount = status?.clientCount ?? 0;
    if (!state) return 'TCP状态：未知';
    const labelMap: Record<string, string> = {
        online: '已连接',
        connected: '已连接',
        listening: '监听中',
        partial: '部分连接',
        connecting: '重连中',
        reconnecting: '重连中',
        offline: '已断开',
        disconnected: '已断开',
        stopped: '已断开',
        idle: '已断开',
        error: '已断开',
        failed: '已断开',
    };
    const label = labelMap[state.toLowerCase()] ?? state;
    const clients = mode === 'TCP Server' && clientCount > 0 ? `·${clientCount}连接` : '';
    return `TCP状态：${label}${clients}`;
};

const tcpStateColor = (status?: TcpRuntimeStatus) => {
    const state = status?.state?.toLowerCase();
    if (!state) return 'default';
    if (['online', 'connected'].includes(state)) return 'green';
    if (['listening', 'partial', 'connecting', 'reconnecting'].includes(state)) return 'processing';
    if (['error', 'failed'].includes(state)) return 'red';
    return 'default';
};

function DeviceDebug({
    item,
    open,
    onOpen,
    onClose,
}: {
    item: Device.Overview;
    open: boolean;
    onOpen: () => void;
    onClose: () => void;
}) {
    const closeOnUnmount = useRef({ open, onClose });
    closeOnUnmount.current = { open, onClose };
    useEffect(
        () => () => {
            if (closeOnUnmount.current.open) closeOnUnmount.current.onClose();
        },
        []
    );
    const { packets, toggle } = useDeviceDebug(item.id, open && item.debug_enabled === true);
    return (
        <PacketDebugPanel
            scope="device"
            protocol={item.protocol_type ?? ''}
            buttonClassName={DEVICE_CARD_ACTION_BUTTON_CLASS}
            title={`设备调试 · ${item.name}`}
            enabled={item.debug_enabled === true}
            open={open}
            pending={toggle.isPending}
            loading={packets.isLoading}
            error={packets.error}
            connectionError={packets.connectionError}
            retry={packets.refetch}
            acquisitions={packets.data}
            onToggle={() => toggle.mutate(!item.debug_enabled)}
            onOpen={onOpen}
            onClose={onClose}
        />
    );
}

interface DeviceGridItemProps {
    device: Device.Overview;
    online: boolean;
    /** 当前行内实际占用的列数，由网格计算。 */
    span: number;
    dragHandle?: ReactNode;
    isDebugOpen: boolean;
    onOpenDebug: (deviceId: string) => void;
    onCloseDebug: (deviceId: string) => void;
    linkById: ReadonlyMap<string, Link.Item>;
    onHistory: (device: Device.Overview) => void;
    onShare: (device: Device.Overview) => void;
    onEdit: (device: Device.Overview) => void;
    onRemove: (device: Device.Overview) => void;
    isCommandPopoverOpen: boolean;
    activeCommandDevice: Device.Overview | null;
    activeCommandFunc: Device.CommandOperation | null;
    isCommandLoading: boolean;
    commandPending: boolean;
    onSubmitCommand: (deviceId: string, data: Device.Command) => void;
    onOpenCommandPopover: (device: Device.Overview) => void;
    onSelectCommandOperation: (operation: Device.CommandOperation) => void;
    onCloseCommandPopover: () => void;
}

const DeviceGridItem = memo(
    ({
        device,
        online,
        span,
        dragHandle,
        isDebugOpen,
        onOpenDebug,
        onCloseDebug,
        linkById,
        onHistory,
        onShare,
        onEdit,
        onRemove,
        isCommandPopoverOpen,
        activeCommandDevice,
        activeCommandFunc,
        isCommandLoading,
        commandPending,
        onSubmitCommand,
        onOpenCommandPopover,
        onSelectCommandOperation,
        onCloseCommandPopover,
    }: DeviceGridItemProps) => {
        const items = useMemo(() => buildCardItems(device), [device]);
        const wide = getDeviceDisplayElementCount(device) >= WIDE_DEVICE_CARD_ITEM_COUNT;
        const spanStyle = useMemo<CSSProperties | undefined>(
            () => (span > 1 ? { gridColumn: `span ${span}` } : undefined),
            [span]
        );
        const commandOperations =
            activeCommandDevice?.commandOperations ?? EMPTY_COMMAND_OPERATIONS;
        const canRemoteControl = device.remote_control !== false;
        const link = linkById.get(device.link_id);
        const isTcp = device.edge_node_id ? device.edge_transport === 'tcp' : !!device.link_id;
        const tcpStatus = isTcp ? tcpRuntimeStatus(device, link) : undefined;
        const registrationConfigured =
            !device.edge_node_id &&
            device.link_mode === 'TCP Server' &&
            device.registration?.mode !== undefined &&
            device.registration.mode !== 'OFF' &&
            !!device.registration.content?.trim();
        const openDebug = useCallback(() => onOpenDebug(device.id), [device.id, onOpenDebug]);
        const closeDebug = useCallback(() => onCloseDebug(device.id), [device.id, onCloseDebug]);
        return (
            <div className="flex h-full min-w-0 flex-col" style={spanStyle}>
                <DeviceCard
                    title={
                        <Flex
                            justify="space-between"
                            align="start"
                            gap={6}
                            className="w-full min-w-0"
                        >
                            <div className="min-w-0 flex-1 text-left">
                                <Tooltip title={device.name}>
                                    <div className="truncate whitespace-nowrap text-[13px] font-semibold leading-4 text-slate-900">
                                        {device.name}
                                    </div>
                                </Tooltip>
                                <Tooltip
                                    title={`编码：${device.device_code} · 设备 ID：${device.id}`}
                                >
                                    <div className="mt-0.5 truncate text-[11px] font-normal leading-3.5 text-slate-400">
                                        编码：{device.device_code}
                                    </div>
                                </Tooltip>
                            </div>
                            <Flex align="center" gap={2} className="shrink-0">
                                <Tag
                                    color={online ? 'success' : 'error'}
                                    className="!mr-0 shrink-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                >
                                    {online ? '在线' : '离线'}
                                </Tag>
                                {dragHandle}
                            </Flex>
                        </Flex>
                    }
                    subtitle={
                        <div className="flex w-full min-w-0 flex-col gap-0.5">
                            <div className="flex w-full min-w-0 flex-wrap items-center gap-1">
                                {device.edge_node_id ? (
                                    <>
                                        <Tag
                                            color="blue"
                                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                        >
                                            边缘：{edgeNodeLabel(device)}
                                        </Tag>
                                        <Tag
                                            color="cyan"
                                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                        >
                                            {edgeEndpointLabel(device)}
                                        </Tag>
                                        {isTcp && (
                                            <Tooltip title={tcpStatus?.reason || undefined}>
                                                <Tag
                                                    color={tcpStateColor(tcpStatus)}
                                                    className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                                >
                                                    {tcpStateText(tcpStatus, device.edge_mode)}
                                                </Tag>
                                            </Tooltip>
                                        )}
                                    </>
                                ) : (
                                    <Tag
                                        color="blue"
                                        className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                    >
                                        {device.link_name || '未绑定连接'}
                                    </Tag>
                                )}
                                {!device.edge_node_id && isTcp && (
                                    <Tooltip title={tcpStatus?.reason || undefined}>
                                        <Tag
                                            color={tcpStateColor(tcpStatus)}
                                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                        >
                                            {tcpStateText(tcpStatus, device.link_mode)}
                                        </Tag>
                                    </Tooltip>
                                )}
                                {registrationConfigured && (
                                    <Tag
                                        color={device.connected ? 'green' : 'default'}
                                        className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                    >
                                        注册：{device.connected ? '已注册' : '未注册'}
                                    </Tag>
                                )}
                                <Tag
                                    color="purple"
                                    className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                >
                                    {device.protocol_name || device.protocol_type || '未配置协议'}
                                </Tag>
                            </div>
                            <div
                                className="truncate text-[11px] leading-3.5 text-slate-400"
                                title={`上报时间：${formatDateTime(device.reportTime)}`}
                            >
                                上报时间：{formatDateTime(device.reportTime)}
                            </div>
                        </div>
                    }
                    items={items}
                    column={wide ? 8 : 4}
                    extra={
                        <Flex align="center" justify="center" gap={6} className="w-full min-w-0">
                            <Popover
                                open={isCommandPopoverOpen}
                                trigger="click"
                                placement="bottomRight"
                                content={
                                    isCommandPopoverOpen &&
                                    activeCommandFunc &&
                                    activeCommandDevice ? (
                                        <CommandPopover
                                            key={
                                                activeCommandFunc.mqttMessageId ??
                                                activeCommandFunc.name
                                            }
                                            pending={commandPending}
                                            onSubmit={onSubmitCommand}
                                            device={activeCommandDevice}
                                            online={online}
                                            func={activeCommandFunc}
                                            onClose={onCloseCommandPopover}
                                        />
                                    ) : isCommandPopoverOpen && commandOperations.length ? (
                                        <Space orientation="vertical" size={4}>
                                            {commandOperations.map((operation) => (
                                                <Button
                                                    key={operation.name}
                                                    type="text"
                                                    className="!h-8 !px-3"
                                                    onClick={() =>
                                                        onSelectCommandOperation(operation)
                                                    }
                                                >
                                                    {operation.name}
                                                </Button>
                                            ))}
                                        </Space>
                                    ) : null
                                }
                                onOpenChange={(open) => {
                                    if (!open) onCloseCommandPopover();
                                }}
                            >
                                <Tooltip
                                    title={
                                        !canRemoteControl
                                            ? '该设备未开启远程控制'
                                            : !device.can_command
                                              ? '当前账号没有设备下发权限'
                                              : online
                                                ? '下发指令'
                                                : '设备离线（点击后将提示）'
                                    }
                                >
                                    <Button
                                        type="text"
                                        size="small"
                                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                                        icon={<SendOutlined />}
                                        disabled={!device.can_command || !canRemoteControl}
                                        loading={isCommandLoading}
                                        onClick={() => onOpenCommandPopover(device)}
                                    />
                                </Tooltip>
                            </Popover>
                            {device.can_edit && (
                                <DeviceDebug
                                    item={device}
                                    open={isDebugOpen}
                                    onOpen={openDebug}
                                    onClose={closeDebug}
                                />
                            )}
                            <Tooltip title="历史数据">
                                <Button
                                    type="text"
                                    size="small"
                                    className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                                    icon={<HistoryOutlined />}
                                    onClick={() => onHistory(device)}
                                />
                            </Tooltip>
                            {device.can_share && (
                                <Tooltip title="分享设备">
                                    <Button
                                        type="text"
                                        size="small"
                                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                                        icon={<ShareAltOutlined />}
                                        onClick={() => onShare(device)}
                                    />
                                </Tooltip>
                            )}
                            {device.can_edit && (
                                <Tooltip title="编辑设备">
                                    <Button
                                        type="text"
                                        size="small"
                                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                                        icon={<EditOutlined />}
                                        onClick={() => onEdit(device)}
                                    />
                                </Tooltip>
                            )}
                            {device.can_delete && (
                                <Tooltip title="删除设备">
                                    <Button
                                        type="text"
                                        danger
                                        size="small"
                                        className={DEVICE_CARD_DANGER_BUTTON_CLASS}
                                        icon={<DeleteOutlined />}
                                        onClick={() => onRemove(device)}
                                    />
                                </Tooltip>
                            )}
                        </Flex>
                    }
                />
            </div>
        );
    }
);

const getDeviceKey = (device: Device.Overview) => device.id;
const getDeviceSpan = (device: Device.Overview) =>
    getDeviceDisplayElementCount(device) >= WIDE_DEVICE_CARD_ITEM_COUNT ? 2 : 1;

const SortableDeviceCard = memo(
    ({
        device,
        sortDisabled,
        ...itemProps
    }: Omit<DeviceGridItemProps, 'online' | 'span' | 'dragHandle'> & {
        sortDisabled: boolean;
    }) => {
        const span = getDeviceSpan(device);
        const handle = useSortable({ id: device.id, disabled: sortDisabled });
        return (
            <div
                ref={handle.setNodeRef}
                data-device-id={device.id}
                className="flex h-full min-w-0 flex-col motion-reduce:transition-none!"
                style={{
                    gridColumn: span > 1 ? `span ${span}` : undefined,
                    transform: CSS.Translate.toString(handle.transform),
                    transition: handle.transition,
                    position: 'relative',
                    zIndex: handle.isDragging ? 10 : undefined,
                    opacity: handle.isDragging ? 0.82 : undefined,
                }}
            >
                <DeviceGridItem
                    device={device}
                    span={1}
                    online={isDeviceOnline(device)}
                    dragHandle={
                        <Button
                            ref={handle.setActivatorNodeRef}
                            type="text"
                            size="small"
                            icon={<HolderOutlined />}
                            disabled={sortDisabled}
                            aria-label="拖动排序"
                            title={
                                sortDisabled
                                    ? '搜索筛选中暂不可拖动排序'
                                    : '按住拖动可自由调整卡片顺序（支持方向键排序）'
                            }
                            className="!flex !h-5 !w-5 !cursor-grab items-center justify-center !p-0 text-slate-400 hover:!bg-slate-100 hover:!text-slate-700 active:!cursor-grabbing"
                            style={{ touchAction: 'none' }}
                            {...handle.attributes}
                            {...handle.listeners}
                        />
                    }
                    {...itemProps}
                />
            </div>
        );
    }
);

export interface DeviceGridProps {
    devices: Device.Overview[];
    sortDisabled?: boolean;
    onReorder?: (sectionDevices: Device.Overview[], deviceIds: string[]) => void;
    debugDeviceId?: string;
    onOpenDebug: (deviceId: string) => void;
    onCloseDebug: (deviceId: string) => void;
    linkById: ReadonlyMap<string, Link.Item>;
    onHistory: (device: Device.Overview) => void;
    onShare: (device: Device.Overview) => void;
    onEdit: (device: Device.Overview) => void;
    onRemove: (device: Device.Overview) => void;
    commandPopoverOpen: boolean;
    commandDeviceId?: string;
    commandDevice: Device.Overview | null;
    commandFunc: Device.CommandOperation | null;
    commandLoadingId?: string;
    commandPending: boolean;
    onSubmitCommand: (deviceId: string, data: Device.Command) => void;
    onOpenCommandPopover: (device: Device.Overview) => void;
    onSelectCommandOperation: (operation: Device.CommandOperation) => void;
    onCloseCommandPopover: () => void;
}

export const DeviceGrid = memo(
    ({
        devices,
        sortDisabled = false,
        onReorder,
        debugDeviceId,
        commandPopoverOpen,
        commandDeviceId,
        commandDevice,
        commandFunc,
        commandLoadingId,
        ...sharedProps
    }: DeviceGridProps) => {
        const sensors = useSensors(
            useSensor(PointerSensor, { activationConstraint: { distance: 4 } }),
            useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates })
        );
        const deviceIds = useMemo(() => devices.map(getDeviceKey), [devices]);
        const handleDragEnd = useCallback(
            ({ active, over }: DragEndEvent) => {
                if (!over || active.id === over.id || !onReorder) return;
                const from = deviceIds.indexOf(String(active.id));
                const to = deviceIds.indexOf(String(over.id));
                if (from < 0 || to < 0 || from === to) return;
                onReorder(devices, arrayMove(deviceIds, from, to));
            },
            [deviceIds, devices, onReorder]
        );
        if (devices.length === 0) return null;
        const perCardProps = (device: Device.Overview) => {
            const isCommandPopoverOpen = commandPopoverOpen && commandDeviceId === device.id;
            return {
                isDebugOpen: debugDeviceId === device.id,
                isCommandPopoverOpen,
                isCommandLoading: commandLoadingId === device.id,
                activeCommandDevice: isCommandPopoverOpen ? commandDevice : null,
                activeCommandFunc: isCommandPopoverOpen ? commandFunc : null,
            };
        };
        if (devices.length > DEVICE_SORTABLE_LIMIT) {
            return (
                <VirtualGrid
                    className="mt-2 w-full"
                    rowClassName="items-stretch"
                    items={devices}
                    getItemKey={getDeviceKey}
                    getItemSpan={getDeviceSpan}
                    minItemWidth={DEVICE_CARD_MIN_WIDTH}
                    maxColumns={DEVICE_MAX_COLUMNS}
                    estimateSize={240}
                    gap={DEVICE_GRID_GAP}
                    overscan={3}
                >
                    {(device, span) => (
                        <DeviceGridItem
                            key={device.id}
                            device={device}
                            span={span}
                            online={isDeviceOnline(device)}
                            {...perCardProps(device)}
                            {...sharedProps}
                        />
                    )}
                </VirtualGrid>
            );
        }
        return (
            <DndContext
                sensors={sensors}
                collisionDetection={closestCenter}
                onDragEnd={handleDragEnd}
            >
                <SortableContext items={deviceIds} strategy={rectSortingStrategy}>
                    <div
                        className="mt-2 grid items-stretch gap-2"
                        style={{
                            gridTemplateColumns: `repeat(auto-fill, minmax(min(max(${DEVICE_CARD_MIN_WIDTH}px, calc((100% - ${(DEVICE_MAX_COLUMNS - 1) * DEVICE_GRID_GAP + 4}px) / ${DEVICE_MAX_COLUMNS})), 100%), 1fr))`,
                            gridAutoFlow: 'row dense',
                        }}
                    >
                        {devices.map((device) => (
                            <SortableDeviceCard
                                key={device.id}
                                device={device}
                                sortDisabled={sortDisabled || devices.length <= 1}
                                {...perCardProps(device)}
                                {...sharedProps}
                            />
                        ))}
                    </div>
                </SortableContext>
            </DndContext>
        );
    }
);
