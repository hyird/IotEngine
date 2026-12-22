import { Button, Card, Flex, Popconfirm, Space, Tag } from 'antd';
import type { ReactNode } from 'react';
import { SortableGroupList } from '@/components/sortable_group_list';
import { type DerivedPoint, derivedDataType, isDerivedInteger } from '@/utils/derived_point';
import { orderPoints } from '@/utils/point_order';
import { DERIVED_KIND_LABELS } from '../derived/point';
import type { DeviceTypeCommonConfig, Protocol } from '../protocol.types';
import { protocolDerivedPoints } from './points';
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
        <Card
            size="small"
            hoverable
            className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
        >
            <Flex justify="space-between" gap={12} align="start" className="mb-2">
                <div className="min-w-0 flex-1">
                    <div className="truncate text-sm font-semibold text-slate-800">{name}</div>
                    <div className="mt-0.5 truncate text-[12px] text-slate-400">{subtitle}</div>
                </div>
                <Space size={4} className="shrink-0">
                    {dragHandle}
                    {actions}
                </Space>
            </Flex>
            <Space size={6} wrap className="mb-2">
                {tags}
            </Space>
            {note ? <div className="break-all text-xs leading-5 text-slate-500">{note}</div> : null}
        </Card>
    );
}

interface ProtocolPointsCardsProps<T extends NativePoint, P extends Protocol.Type = Protocol.Type> {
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
export function ProtocolPointsCards<
    T extends NativePoint,
    P extends Protocol.Type = Protocol.Type,
>({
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
    const derivedPoints = activeType ? protocolDerivedPoints(activeType) : [];
    const config = activeType?.config as DeviceTypeCommonConfig | undefined;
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
        <Card
            size="small"
            hoverable
            className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
        >
            <Flex justify="space-between" gap={12} align="start" className="mb-2">
                <div className="min-w-0 flex-1">
                    <div className="truncate text-sm font-semibold text-slate-800">
                        {point.name}
                    </div>
                    <div className="mt-0.5 text-[12px] text-slate-400">
                        {DERIVED_KIND_LABELS[point.kind]}
                    </div>
                </div>
                <Space size={4} className="shrink-0">
                    {dragHandle}
                    {editable && (
                        <>
                            <Button
                                size="small"
                                type="link"
                                disabled={saving}
                                onClick={() => editDerived(point)}
                            >
                                编辑
                            </Button>
                            <Popconfirm
                                title="删除此派生值？引用它的公式也需要修改。"
                                disabled={saving}
                                onConfirm={() => persist(rows.filter((row) => row.id !== point.id))}
                            >
                                <Button size="small" type="link" danger disabled={saving}>
                                    删除
                                </Button>
                            </Popconfirm>
                        </>
                    )}
                </Space>
            </Flex>
            <Space size={4} wrap className="mb-2">
                <Tag color="purple">派生值</Tag>
                <Tag>只读</Tag>
                {point.unitMode === 'conditional' ? (
                    <Tag color="cyan">条件单位</Tag>
                ) : (
                    point.unit && <Tag>{point.unit}</Tag>
                )}
                {point.kind !== 'expression' && <Tag>{point.windowSeconds} 秒窗口</Tag>}
                <Tag>{derivedDataType(point)}</Tag>
                {isDerivedInteger(derivedDataType(point)) && (
                    <Tag>{point.rounding === 'truncate' ? '向零截断' : '四舍五入'}</Tag>
                )}
                {!point.visible && <Tag>隐藏</Tag>}
            </Space>
            <div className="break-all text-xs leading-5 text-slate-500">
                {point.kind === 'expression' ? point.expression : `统计输入：${point.sourceAlias}`}
            </div>
        </Card>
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
                        {derivedCount > 0 ? <Tag color="purple">派生 {derivedCount}</Tag> : null}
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
