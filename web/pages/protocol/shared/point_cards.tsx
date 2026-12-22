import { Button } from '@heroui/react/button';
import type { ReactNode } from 'react';
import { SortableGroupList } from '@/components/sortable_group_list';
import { Panel } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { type DerivedPoint, derivedDataType, isDerivedInteger } from '@/utils/derived_point';
import { orderPoints } from '@/utils/point_order';
import { DERIVED_KIND_LABELS } from '../derived/point';
import type { ProtocolType } from '../protocol.types';
import type { ProtocolConfigShell } from './use_config_shell';

interface NativePoint {
    id: string;
    name: string;
    group?: string;
}

type PointRow<T extends NativePoint> =
    | (T & { pointType: 'native' })
    | (DerivedPoint & { pointType: 'derived' });

/** 与 Modbus/S7 卡片一致的协议点位小卡片。 */
export function PointCard({
    name,
    subtitle,
    tags,
    note,
    actions,
    dragHandle,
}: {
    name: string;
    subtitle: ReactNode;
    tags: ReactNode;
    note?: ReactNode;
    actions?: ReactNode;
    dragHandle: ReactNode;
}) {
    return (
        <Panel
            size="small"
            hoverable
            className="h-full border-separator shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
        >
            <div className="flex items-start justify-between gap-3 mb-2">
                <div className="min-w-0 flex-1">
                    <div className="truncate text-sm font-semibold text-foreground">{name}</div>
                    <div className="mt-0.5 truncate text-[12px] text-muted">{subtitle}</div>
                </div>
                <div className="inline-flex items-center gap-1 shrink-0">
                    {dragHandle}
                    {actions}
                </div>
            </div>
            <div className="inline-flex flex-wrap items-center gap-1.5 mb-2">{tags}</div>
            {note ? <div className="break-all text-xs leading-5 text-muted">{note}</div> : null}
        </Panel>
    );
}

interface ProtocolPointsCardsProps<T extends NativePoint, P extends ProtocolType = ProtocolType> {
    nativePoints: readonly T[];
    nativeKey: 'registers' | 'areas' | 'funcs' | 'points';
    shell: ProtocolConfigShell<P>;
    /** 原生点位的小卡片，拖拽手柄由列表提供。 */
    renderNative: (point: T, dragHandle: ReactNode) => ReactNode;
    editDerived: (point: DerivedPoint) => void;
    minItemWidth: number;
    empty: ReactNode;
    /** 分组标题中原生点位的统计标签，如寄存器类型数量。 */
    nativeMeta?: (points: T[]) => ReactNode;
}

/** 原生点位与派生值共用分组卡片，排序、换组和派生值删除走同一次配置保存。 */
export function ProtocolPointsCards<T extends NativePoint, P extends ProtocolType = ProtocolType>({
    nativePoints,
    nativeKey,
    shell,
    renderNative,
    editDerived,
    minItemWidth,
    empty,
    nativeMeta,
}: ProtocolPointsCardsProps<T, P>) {
    const { activeType, canEdit: editable, saveMutation } = shell;
    const saving = saveMutation.isPending;
    const config = activeType?.config;
    const derivedPoints = config?.derivedPoints ?? [];
    const nativeById = new Map(nativePoints.map((point) => [point.id, point]));
    const rows = orderPoints<PointRow<T>>(
        [
            ...nativePoints.map((point) => ({ ...point, pointType: 'native' as const })),
            ...derivedPoints.map((point) => ({ ...point, pointType: 'derived' as const })),
        ],
        config?.pointOrder
    );
    const persist = (next: PointRow<T>[]) => {
        if (!activeType) throw new Error('设备类型不存在');
        const native: T[] = [];
        const derived: DerivedPoint[] = [];
        for (const row of next) {
            if (row.pointType === 'native') {
                const original = nativeById.get(row.id);
                if (original) native.push({ ...original, group: row.group || undefined });
            } else {
                const { pointType: _, ...point } = row;
                derived.push({ ...point, group: point.group || undefined });
            }
        }
        return saveMutation.mutateAsync({
            id: activeType.id,
            config: {
                ...activeType.config,
                [nativeKey]: native,
                derivedPoints: derived,
                pointOrder: orderPoints(next).map((point) => point.id),
            },
        });
    };
    const renderDerived = (point: DerivedPoint, dragHandle: ReactNode) => (
        <Panel
            size="small"
            hoverable
            className="h-full border-separator shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
        >
            <div className="flex items-start justify-between gap-3 mb-2">
                <div className="min-w-0 flex-1">
                    <div className="truncate text-sm font-semibold text-foreground">
                        {point.name}
                    </div>
                    <div className="mt-0.5 text-[12px] text-muted">
                        {DERIVED_KIND_LABELS[point.kind]}
                    </div>
                </div>
                <div className="inline-flex items-center gap-1 shrink-0">
                    {dragHandle}
                    {editable && (
                        <>
                            <Button
                                className="text-accent"
                                size="sm"
                                variant="ghost"
                                isDisabled={saving}
                                onPress={() => editDerived(point)}
                            >
                                编辑
                            </Button>
                            <ConfirmAction
                                title="删除此派生值？引用它的公式也需要修改。"
                                disabled={saving}
                                onConfirm={() => persist(rows.filter((row) => row.id !== point.id))}
                            >
                                <Button size="sm" variant="danger-soft" isDisabled={saving}>
                                    删除
                                </Button>
                            </ConfirmAction>
                        </>
                    )}
                </div>
            </div>
            <div className="inline-flex flex-wrap items-center gap-1 mb-2">
                <StatusChip color="purple">派生值</StatusChip>
                <StatusChip>只读</StatusChip>
                {point.unitMode === 'conditional' ? (
                    <StatusChip color="cyan">条件单位</StatusChip>
                ) : (
                    point.unit && <StatusChip>{point.unit}</StatusChip>
                )}
                {point.kind !== 'expression' && (
                    <StatusChip>{point.windowSeconds} 秒窗口</StatusChip>
                )}
                <StatusChip>{derivedDataType(point)}</StatusChip>
                {isDerivedInteger(derivedDataType(point)) && (
                    <StatusChip>
                        {point.rounding === 'truncate' ? '向零截断' : '四舍五入'}
                    </StatusChip>
                )}
                {!point.visible && <StatusChip>隐藏</StatusChip>}
            </div>
            <div className="break-all text-xs leading-5 text-muted">
                {point.kind === 'expression' ? point.expression : `统计输入：${point.sourceAlias}`}
            </div>
        </Panel>
    );
    return (
        <SortableGroupList<PointRow<T>>
            grouped
            items={rows}
            minItemWidth={minItemWidth}
            disabled={!editable || saving}
            empty={empty}
            onReorder={persist}
            groupMeta={(items) => {
                const native = items.flatMap((row) =>
                    row.pointType === 'native' ? (nativeById.get(row.id) ?? []) : []
                );
                const derivedCount = items.length - native.length;
                return (
                    <>
                        {nativeMeta?.(native)}
                        {derivedCount > 0 ? (
                            <StatusChip color="purple">派生 {derivedCount}</StatusChip>
                        ) : null}
                    </>
                );
            }}
            renderItem={(row, dragHandle) =>
                row.pointType === 'native'
                    ? renderNative(nativeById.get(row.id) ?? row, dragHandle)
                    : renderDerived(row, dragHandle)
            }
        />
    );
}
