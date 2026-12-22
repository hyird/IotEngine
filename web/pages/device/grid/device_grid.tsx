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
import { GripVertical } from 'lucide-react';

import { memo, useCallback, useMemo } from 'react';
import { VirtualGrid } from '@/components/virtual_grid';
import type { Device } from '../device.types';
import { getDeviceSpan } from './device_card_items';
import { DeviceGridItem, type DeviceGridItemProps } from './device_grid_item';
import { isDeviceOnline } from './device_projection';

const DEVICE_GRID_GAP = 8;
const DEVICE_CARD_MIN_WIDTH = 240;
const DEVICE_MAX_COLUMNS = 5;
const DEVICE_SORTABLE_LIMIT = 120;

const getDeviceKey = (device: Device.Overview) => device.id;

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
                        <button
                            ref={handle.setActivatorNodeRef}
                            type="button"
                            disabled={sortDisabled}
                            aria-label="拖动排序"
                            title={
                                sortDisabled
                                    ? '搜索筛选中暂不可拖动排序'
                                    : '按住拖动可自由调整卡片顺序（支持方向键排序）'
                            }
                            className="inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 !flex !h-5 !w-5 !cursor-grab items-center justify-center !p-0 text-muted hover:!bg-default hover:!text-secondary active:!cursor-grabbing"
                            style={{ touchAction: 'none' }}
                            {...handle.attributes}
                            {...handle.listeners}
                        >
                            <GripVertical size="1em" />
                        </button>
                    }
                    {...itemProps}
                />
            </div>
        );
    }
);

interface DeviceGridProps
    extends Omit<
        DeviceGridItemProps,
        | 'device'
        | 'span'
        | 'online'
        | 'dragHandle'
        | 'isDebugOpen'
        | 'isCommandPopoverOpen'
        | 'activeCommandDevice'
        | 'activeCommandFunc'
        | 'isCommandLoading'
    > {
    devices: Device.Overview[];
    sortDisabled?: boolean;
    onReorder?: (sectionDevices: Device.Overview[], deviceIds: string[]) => void;
    debugDeviceId?: string;
    commandPopoverOpen: boolean;
    commandDeviceId?: string;
    commandDevice: Device.Overview | null;
    commandFunc: Device.CommandOperation | null;
    commandLoadingId?: string;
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
