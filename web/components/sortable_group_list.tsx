import {
    type Collision,
    type CollisionDetection,
    closestCenter,
    DndContext,
    type DragEndEvent,
    type DraggableAttributes,
    type DraggableSyntheticListeners,
    DragOverlay,
    type KeyboardCoordinateGetter,
    KeyboardSensor,
    PointerSensor,
    pointerWithin,
    type UniqueIdentifier,
    useSensor,
    useSensors,
} from '@dnd-kit/core';
import {
    arrayMove,
    rectSortingStrategy,
    SortableContext,
    useSortable,
    verticalListSortingStrategy,
} from '@dnd-kit/sortable';
import { CSS } from '@dnd-kit/utilities';
import { toast } from '@heroui/react/toast';
import { GripVertical } from 'lucide-react';
import type { CSSProperties, HTMLAttributes, ReactNode } from 'react';
import { createContext, useContext, useMemo, useRef, useState } from 'react';
import { DataTable, type TableProps } from '@/components/ui/data_table';
import { EmptyState } from '@/components/ui/feedback';
import { StatusChip } from '@/components/ui/status';
import { orderPoints } from '@/utils/point_order';

interface SortableItem {
    id: string;
    group?: string;
    sortable?: boolean;
}

interface GroupSection<T> {
    /** 数字 ID 与业务字符串 ID 分属不同类型，不会冲突。 */
    id: number;
    name: string;
    items: T[];
}

interface SortableGroupListProps<T extends SortableItem> {
    items: readonly T[];
    grouped?: boolean;
    disabled?: boolean;
    empty?: ReactNode;
    /** 分组标题右侧的统计标签。 */
    groupMeta?: (items: T[]) => ReactNode;
    sectionClassName?: string;
    onReorder: (items: T[]) => Promise<unknown>;
}

type SortableGroupListView<T extends SortableItem> =
    | {
          table: Omit<TableProps<T>, 'components' | 'dataSource' | 'rowKey' | 'onRow'>;
          grouped?: false;
          renderItem?: never;
          minItemWidth?: never;
      }
    | {
          table?: never;
          renderItem: (item: T, dragHandle: ReactNode, index: number) => ReactNode;
          minItemWidth: number;
      };

const SortableHandleContext = createContext<ReactNode>(null);

/** 放在表格的排序列中，复用列表的指针和键盘拖拽手柄。 */
export function SortableGroupHandle() {
    return useContext(SortableHandleContext);
}

const groupName = (item: SortableItem) => item.group?.trim() ?? '';

interface DragHandleProps {
    attributes: DraggableAttributes;
    listeners: DraggableSyntheticListeners;
    setActivatorNodeRef: (element: HTMLElement | null) => void;
    disabled: boolean;
}

function DragHandle({ attributes, listeners, setActivatorNodeRef, disabled }: DragHandleProps) {
    return (
        <button
            ref={setActivatorNodeRef}
            type="button"
            disabled={disabled}
            aria-label="拖动排序"
            title="拖动排序；也可按空格选中、方向键移动、空格确认，Escape 取消"
            className="inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 !cursor-grab active:!cursor-grabbing"
            style={{ touchAction: 'none' }}
            {...attributes}
            {...listeners}
        >
            <GripVertical size="1em" />
        </button>
    );
}

function useSortableFrame(id: string, disabled: boolean, tableRow: boolean) {
    const handle = useSortable({
        id,
        disabled,
        transition: tableRow ? { duration: 180, easing: 'ease' } : undefined,
        animateLayoutChanges: ({ isSorting, wasDragging }) => isSorting || wasDragging,
    });
    const style: CSSProperties = {
        transform: CSS.Translate.toString(
            tableRow && handle.transform ? { ...handle.transform, x: 0 } : handle.transform
        ),
        transition: handle.transition,
        position: 'relative',
        zIndex: handle.isDragging ? 2 : undefined,
        opacity: handle.isDragging && !tableRow ? 0.75 : undefined,
        background: tableRow && handle.isDragging ? 'var(--surface)' : undefined,
        boxShadow: tableRow && handle.isDragging ? '0 4px 12px rgb(0 0 0 / 12%)' : undefined,
    };
    return {
        setNodeRef: handle.setNodeRef,
        style,
        dragHandle: (
            <DragHandle
                attributes={handle.attributes}
                listeners={handle.listeners}
                setActivatorNodeRef={handle.setActivatorNodeRef}
                disabled={disabled}
            />
        ),
    };
}

interface SortableTableRowProps extends HTMLAttributes<HTMLTableRowElement> {
    'data-row-key': string;
    'data-sort-disabled': boolean;
}

function SortableTableRow({
    'data-row-key': id,
    'data-sort-disabled': disabled,
    children,
    style,
    className,
    ...props
}: SortableTableRowProps) {
    const frame = useSortableFrame(id, disabled, true);
    return (
        <SortableHandleContext.Provider value={frame.dragHandle}>
            <tr
                {...props}
                data-row-key={id}
                ref={frame.setNodeRef}
                className={`${className ?? ''} motion-reduce:transition-none!`}
                style={{ ...style, ...frame.style }}
            >
                {children}
            </tr>
        </SortableHandleContext.Provider>
    );
}

const sortableTableComponents = { body: { row: SortableTableRow } };

function SortableItemFrame<T extends SortableItem>({
    item,
    index,
    disabled,
    renderItem,
}: {
    item: T;
    index: number;
    disabled: boolean;
    renderItem: (item: T, dragHandle: ReactNode, index: number) => ReactNode;
}) {
    const frame = useSortableFrame(item.id, disabled, false);
    return (
        <div
            ref={frame.setNodeRef}
            data-point-id={item.id}
            className="h-full min-w-0 motion-reduce:transition-none!"
            style={frame.style}
        >
            {renderItem(item, frame.dragHandle, index)}
        </div>
    );
}

function ItemGrid({ minItemWidth, children }: { minItemWidth: number; children: ReactNode }) {
    return (
        <div
            className="grid gap-3"
            style={{
                gridTemplateColumns: `repeat(auto-fill, minmax(min(${minItemWidth}px, 100%), 1fr))`,
            }}
        >
            {children}
        </div>
    );
}

function GroupSectionFrame<T>({
    section,
    disabled,
    className,
    meta,
    children,
}: {
    section: GroupSection<T>;
    disabled: boolean;
    className: string;
    meta?: ReactNode;
    children: ReactNode;
}) {
    // 未分组只作为投放目标，不参与分组之间的排序。
    const handle = useSortable({
        id: section.id,
        disabled: { draggable: disabled || !section.name, droppable: disabled },
    });
    return (
        <section
            ref={handle.setNodeRef}
            data-card-group={section.name}
            data-group-name={section.name}
            className={`${className} motion-reduce:transition-none!`}
            style={{
                transform: CSS.Translate.toString(handle.transform),
                transition: handle.transition,
                position: 'relative',
                zIndex: handle.isDragging ? 2 : undefined,
                outline: handle.isOver ? '2px dashed var(--accent)' : undefined,
            }}
        >
            <div className="flex flex-wrap items-center justify-between gap-3">
                <div className="min-w-0 text-sm font-semibold text-foreground">
                    {section.name || '未分组'}
                </div>
                <div className="inline-flex flex-wrap items-center gap-1.5">
                    <StatusChip color="blue">{section.items.length} 个</StatusChip>
                    {meta}
                    {section.name && (
                        <DragHandle
                            attributes={handle.attributes}
                            listeners={handle.listeners}
                            setActivatorNodeRef={handle.setActivatorNodeRef}
                            disabled={disabled}
                        />
                    )}
                </div>
            </div>
            <div className="mt-4">
                {section.items.length ? (
                    children
                ) : (
                    <div className="rounded-xl border border-dashed border-border py-4 text-center text-xs text-muted">
                        拖到此处移出分组
                    </div>
                )}
            </div>
        </section>
    );
}

/**
 * 受控的可拖拽列表：拖动期间预览让位，跨组预览不写入配置；
 * 失败或取消时保持原有顺序与分组。
 */
export function SortableGroupList<T extends SortableItem>({
    items,
    renderItem,
    minItemWidth = 240,
    grouped = false,
    disabled = false,
    empty,
    groupMeta,
    sectionClassName = 'rounded-2xl border border-separator bg-surface-secondary/70 p-4',
    table,
    onReorder,
}: SortableGroupListProps<T> & SortableGroupListView<T>) {
    const [saving, setSaving] = useState(false);
    const savingRef = useRef(false);
    const sectionIds = useRef(new Map<string, number>());
    // 空的“未分组”只在拖动卡片时作为投放目标出现，平时不占位。
    const [draggingItem, setDraggingItem] = useState(false);
    const [activeId, setActiveId] = useState<UniqueIdentifier>();
    const [preview, setPreview] = useState<T[]>();
    const collisionPosition = useRef<{ x: number; y: number } | null>(null);
    const previewPosition = useRef<{ x: number; y: number } | null>(null);
    const locked = disabled || saving;
    const layout = useMemo(() => {
        const indices = new Map(items.map((item, index) => [item.id, index]));
        const ordered = grouped ? orderPoints(items) : [...items];
        const sections = new Map<string, GroupSection<T>>();
        const sectionId = (name: string) => {
            let id = sectionIds.current.get(name);
            if (id === undefined) {
                id = sectionIds.current.size;
                sectionIds.current.set(name, id);
            }
            return id;
        };
        for (const item of ordered) {
            const name = grouped ? groupName(item) : '';
            let section = sections.get(name);
            if (!section) {
                section = { id: sectionId(name), name, items: [] };
                sections.set(name, section);
            }
            section.items.push(item);
        }
        if (grouped && sections.size > 0 && !sections.has('')) {
            sections.set('', { id: sectionId(''), name: '', items: [] });
        }
        const groupOf = new Map<UniqueIdentifier, string>();
        for (const section of sections.values()) {
            groupOf.set(section.id, section.name);
            for (const item of section.items) groupOf.set(item.id, section.name);
        }
        return { indices, ordered, sections: [...sections.values()], groupOf };
    }, [items, grouped]);
    // 分组 ID 始终来自受控数据，避免跨组预览导致空组消失或 ID 改变。
    const display = useMemo(() => {
        if (!preview) return layout;
        const sectionByName = new Map(layout.sections.map((section) => [section.name, section]));
        const orderedNames: string[] = [];
        for (const item of preview) {
            const name = grouped ? groupName(item) : '';
            if (sectionByName.has(name) && !orderedNames.includes(name)) orderedNames.push(name);
        }
        for (const section of layout.sections) {
            if (!orderedNames.includes(section.name)) orderedNames.push(section.name);
        }
        const sections = orderedNames.flatMap((name) => {
            const section = sectionByName.get(name);
            if (!section) return [];
            return [
                {
                    ...section,
                    items: preview.filter(
                        (item) => (grouped ? groupName(item) : '') === section.name
                    ),
                },
            ];
        });
        const groupOf = new Map<UniqueIdentifier, string>();
        for (const section of sections) {
            groupOf.set(section.id, section.name);
            for (const item of section.items) groupOf.set(item.id, section.name);
        }
        return { ...layout, ordered: preview, sections, groupOf };
    }, [grouped, layout, preview]);
    const activeItem = items.find((item) => item.id === activeId);

    const isGroupId = (id: UniqueIdentifier) => typeof id === 'number';
    const collisionDetection: CollisionDetection = (args) => {
        if (table && !grouped) {
            if (args.pointerCoordinates && pointerWithin(args).length === 0) return [];
            return closestCenter(args);
        }
        const position = args.pointerCoordinates ?? {
            x: args.collisionRect.left,
            y: args.collisionRect.top,
        };
        collisionPosition.current = position;
        // 换组引发的重排不是新的拖动动作，避免静止指针在收缩的分组间反复换组。
        if (previewPosition.current?.x === position.x && previewPosition.current?.y === position.y)
            return [{ id: args.active.id }];
        const draggingGroup = isGroupId(args.active.id);
        const droppableContainers = draggingGroup
            ? args.droppableContainers.filter(
                  (container) =>
                      isGroupId(container.id) && Boolean(layout.groupOf.get(container.id))
              )
            : args.droppableContainers;
        const scoped = { ...args, droppableContainers };
        const hits: Collision[] = args.pointerCoordinates ? pointerWithin(scoped) : [];
        // 卡片优先于其所在分组，命中卡片时插到该卡片位置。
        const itemHits = hits.filter((hit) => !isGroupId(hit.id));
        if (!draggingGroup && itemHits.length) return itemHits;
        return hits.length ? hits : closestCenter(scoped);
    };
    const keyboardCoordinates: KeyboardCoordinateGetter = (event, args) => {
        const direction = ['ArrowDown', 'ArrowRight'].includes(event.code)
            ? 1
            : ['ArrowUp', 'ArrowLeft'].includes(event.code)
              ? -1
              : 0;
        if (!direction) return;
        event.preventDefault();
        const { active, over, collisionRect, droppableRects, droppableContainers } = args.context;
        if (!active || !collisionRect) return;
        const targets: UniqueIdentifier[] = isGroupId(active.id)
            ? display.sections.filter((section) => section.name).map((section) => section.id)
            : display.sections.flatMap((section) => [
                  ...(grouped ? [section.id] : []),
                  ...section.items.map((item) => item.id),
              ]);
        const current = targets.indexOf(over?.id ?? active.id);
        for (
            let index = current + direction;
            index >= 0 && index < targets.length;
            index += direction
        ) {
            const id = targets[index];
            const rect = droppableRects.get(id);
            if (!droppableContainers.get(id) || !rect) continue;
            return {
                x: rect.left + (rect.width - collisionRect.width) / 2,
                y: isGroupId(id) ? rect.top : rect.top + (rect.height - collisionRect.height) / 2,
            };
        }
    };
    const sensors = useSensors(
        useSensor(PointerSensor, { activationConstraint: { distance: 6 } }),
        useSensor(KeyboardSensor, { coordinateGetter: keyboardCoordinates })
    );

    const nextOrder = (activeId: UniqueIdentifier, overId: UniqueIdentifier): T[] | undefined => {
        const target = display.groupOf.get(overId);
        if (target === undefined) return;
        if (isGroupId(activeId)) {
            const from = display.sections.findIndex((section) => section.id === activeId);
            const to = display.sections.findIndex((section) => section.name === target);
            if (from < 0 || to < 0 || from === to) return;
            return arrayMove(display.sections, from, to).flatMap((section) => section.items);
        }
        const from = display.ordered.findIndex((item) => item.id === activeId);
        if (from < 0) return;
        const source = display.ordered[from];
        const overIndex = display.ordered.findIndex((item) => item.id === overId);
        if (!grouped || groupName(source) === target) {
            if (overIndex < 0 || overIndex === from) return;
            return arrayMove(display.ordered, from, overIndex);
        }
        const rest = display.ordered.filter((item) => item.id !== activeId);
        let insertion = rest.findIndex((item) => item.id === overId);
        if (insertion < 0) {
            // 投放到分组本身时追加到该组末尾；空分组（未分组）追加到列表末尾。
            insertion = rest.length;
            rest.forEach((item, index) => {
                if (groupName(item) === target) insertion = index + 1;
            });
        }
        rest.splice(insertion, 0, {
            ...source,
            group: target,
        });
        return orderPoints(rest);
    };

    const reorder = async ({ active, over }: DragEndEvent) => {
        if (disabled || savingRef.current || !over) {
            setPreview(undefined);
            return;
        }
        const next = nextOrder(active.id, over.id) ?? preview;
        if (!next) {
            setPreview(undefined);
            return;
        }
        setPreview(next);
        savingRef.current = true;
        setSaving(true);
        try {
            await onReorder(next);
        } catch (error) {
            toast.danger(error instanceof Error ? error.message : '排序保存失败，请重试');
        } finally {
            savingRef.current = false;
            setSaving(false);
            setPreview(undefined);
        }
    };

    if (items.length === 0 && !table)
        return <>{empty ?? <EmptyState description="暂无配置项" />}</>;
    const renderGrid = (sectionItems: T[]) => (
        <SortableContext items={sectionItems.map((item) => item.id)} strategy={rectSortingStrategy}>
            <ItemGrid minItemWidth={minItemWidth}>
                {renderItem &&
                    sectionItems.map((item) => (
                        <SortableItemFrame
                            key={item.id}
                            item={item}
                            index={layout.indices.get(item.id) ?? 0}
                            disabled={locked || item.sortable === false}
                            renderItem={renderItem}
                        />
                    ))}
            </ItemGrid>
        </SortableContext>
    );
    return (
        <DndContext
            sensors={sensors}
            collisionDetection={collisionDetection}
            onDragStart={({ active }) => {
                previewPosition.current = null;
                setActiveId(active.id);
                setDraggingItem(!isGroupId(active.id));
            }}
            onDragOver={({ active, over }) => {
                if (
                    !grouped ||
                    locked ||
                    !over ||
                    isGroupId(active.id) ||
                    display.groupOf.get(active.id) === display.groupOf.get(over.id)
                )
                    return;
                const next = nextOrder(active.id, over.id);
                if (next) {
                    previewPosition.current = collisionPosition.current;
                    setPreview(next);
                }
            }}
            onDragCancel={() => {
                setActiveId(undefined);
                setDraggingItem(false);
                setPreview(undefined);
            }}
            onDragEnd={(event) => {
                setActiveId(undefined);
                setDraggingItem(false);
                void reorder(event);
            }}
        >
            <SortableContext
                items={
                    grouped
                        ? display.sections
                              .filter((section) => section.name)
                              .map((section) => section.id)
                        : display.ordered.map((item) => item.id)
                }
                strategy={verticalListSortingStrategy}
            >
                {grouped ? (
                    <div className="flex flex-col gap-6" data-sortable-cards>
                        {display.sections
                            .filter((section) => section.items.length > 0 || draggingItem)
                            .map((section) => (
                                <GroupSectionFrame
                                    key={section.id}
                                    section={section}
                                    disabled={locked}
                                    className={sectionClassName}
                                    meta={groupMeta?.(section.items)}
                                >
                                    {renderGrid(section.items)}
                                </GroupSectionFrame>
                            ))}
                    </div>
                ) : table ? (
                    <DataTable<T>
                        {...table}
                        dataSource={display.ordered}
                        rowKey="id"
                        components={sortableTableComponents}
                        onRow={(item) => ({
                            'data-sort-disabled': locked || item.sortable === false,
                            className: item.sortable === false ? 'opacity-70' : undefined,
                        })}
                    />
                ) : (
                    <div data-sortable-cards>{renderGrid(display.ordered)}</div>
                )}
            </SortableContext>
            {grouped && renderItem && (
                <DragOverlay
                    dropAnimation={
                        window.matchMedia('(prefers-reduced-motion: reduce)').matches
                            ? null
                            : undefined
                    }
                >
                    {activeItem ? (
                        <div aria-hidden="true" inert className="pointer-events-none shadow-xl">
                            {renderItem(activeItem, null, layout.indices.get(activeItem.id) ?? 0)}
                        </div>
                    ) : null}
                </DragOverlay>
            )}
        </DndContext>
    );
}
