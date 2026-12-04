import { DeleteOutlined, DownloadOutlined, EditOutlined, UploadOutlined } from '@ant-design/icons';
import {
    App,
    Button,
    Card,
    Divider,
    Empty,
    Flex,
    Form,
    Input,
    InputNumber,
    Popconfirm,
    Result,
    Select,
    Skeleton,
    Space,
    Switch,
    Tag,
    Tooltip,
} from 'antd';
import type { ReactNode } from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { HelpTip } from '@/components/help_tip';
import { PageContainer } from '@/components/page_container';
import { SortableGroupList } from '@/components/sortable_group_list';
import { usePermissions } from '@/hooks/use_permission';
import { derivedDataType, derivedPointSchema, isDerivedInteger } from '@/utils/derived_point';
import { orderPoints } from '@/utils/point_order';
import {
    DerivedPointsEditor,
    type DerivedPointsEditorHandle,
    type DerivedPointValue,
} from './derived_points_editor';
import { DeviceTypeTree } from './device_type_tree';
import { parseProtocolImport } from '../protocol.schema';
import {
    loadProtocolExportData,
    normalizeRegisterType,
    protocolDerivedPoints,
    protocolPointOptions,
    protocolPointRows,
    useProtocolConfigDelete,
    useProtocolConfigImport,
    useProtocolConfigList,
    useProtocolConfigSave,
    useProtocolExpressionTest,
    validateProtocolExpression,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_LIMITS,
    type DerivedPoint,
    type DeviceTypeBasicCapabilities,
    type DeviceTypeCommonConfig,
    type Modbus,
    type Protocol,
    type SL651,
    type StoragePolicy,
} from '../protocol.types';

export type FormListRow = { id: string; key: number; name: number; fieldKey?: number };

export interface CardField<T> {
    /** 为空时作为卡片底部的整行内容。 */
    label: string;
    /** 问号圆圈悬浮提示。 */
    tooltip?: ReactNode;
    render: (item: T, index: number) => ReactNode;
    /** 放在卡片标题区的操作。 */
    action?: boolean;
    /** 必填标记。 */
    required?: boolean;
}

/** 可编辑草稿项的小卡片：标签纵排，操作与拖拽手柄在标题区。 */
export function FieldCard<T>({
    item,
    index,
    title,
    fields,
    dragHandle,
}: {
    item: T;
    index: number;
    title: ReactNode;
    fields: CardField<T>[];
    dragHandle: ReactNode;
}) {
    return (
        <Card
            size="small"
            className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
            title={title}
            extra={
                <Space size={4}>
                    {fields
                        .filter((field) => field.action)
                        .map((field) => (
                            <span key={field.label}>{field.render(item, index)}</span>
                        ))}
                    {dragHandle}
                </Space>
            }
        >
            <div className="flex flex-col gap-2">
                {fields
                    .filter((field) => !field.action)
                    .map((field) => (
                        <div key={field.label} className="min-w-0">
                            {field.label && (
                                <div className="mb-1 flex items-center gap-1 text-xs text-slate-500">
                                    <span>
                                        {field.required && (
                                            <span className="mr-0.5 text-red-500">*</span>
                                        )}
                                        {field.label}
                                    </span>
                                    {field.tooltip && <HelpTip title={field.tooltip} />}
                                </div>
                            )}
                            {field.render(item, index)}
                        </div>
                    ))}
            </div>
        </Card>
    );
}

/** Form.List 草稿的小卡片：拖动只调整草稿顺序，确认保存后才写入配置。 */
export function FormListCards({
    fields,
    move,
    details,
    title = (index) => `第 ${index + 1} 项`,
    disabled,
    minItemWidth = 320,
}: {
    fields: { key: number; name: number; fieldKey?: number }[];
    move: (from: number, to: number) => void;
    details: CardField<FormListRow>[];
    title?: (index: number) => ReactNode;
    disabled?: boolean;
    minItemWidth?: number;
}) {
    const { has } = usePermissions();
    return (
        <SortableGroupList<FormListRow>
            items={fields.map((field) => ({ ...field, id: String(field.key) }))}
            minItemWidth={minItemWidth}
            disabled={disabled || !has('iot:protocol:edit')}
            onReorder={async (next) => {
                const order = fields.map((field) => field.key);
                next.forEach((field, to) => {
                    const from = order.indexOf(field.key);
                    if (from === to) return;
                    move(from, to);
                    order.splice(to, 0, order.splice(from, 1)[0]);
                });
            }}
            renderItem={(row, dragHandle, index) => (
                <FieldCard
                    item={row}
                    index={index}
                    title={title(index)}
                    fields={details}
                    dragHandle={dragHandle}
                />
            )}
        />
    );
}

const STORAGE_POLICY_OPTIONS: {
    value: StoragePolicy;
    label: string;
}[] = [
    { value: 'report', label: '每次上报' },
    { value: 'change', label: '数据变化时' },
];

/** 基础设置中的整数秒输入：统一控件形态、单位后缀与范围。 */
function DeviceTypeSecondsItem({
    field,
    label,
    tooltip,
    className,
}: {
    field: keyof typeof DEVICE_TYPE_BASIC_LIMITS;
    label: string;
    tooltip: string;
    className?: string;
}) {
    const { min, max } = DEVICE_TYPE_BASIC_LIMITS[field];
    return (
        <Form.Item
            name={field}
            label={label}
            tooltip={tooltip}
            className={className}
            rules={[{ required: true, message: `请输入 ${min}–${max} 的整数秒` }]}
        >
            <InputNumber className="w-full" precision={0} min={min} max={max} suffix="秒" />
        </Form.Item>
    );
}

export const DEVICE_TYPE_NAME_MAX_LENGTH = 50;
export const DEVICE_TYPE_REMARK_MAX_LENGTH = 200;

/**
 * 全部协议设备类型弹窗共用的基础设置。
 * 参数只表达协议能力差异；字段名称、顺序、布局、单位与范围一致，不适用的字段不渲染。
 */
export function DeviceTypeBasicSettings({
    readInterval,
    commandFastRead,
}: DeviceTypeBasicCapabilities) {
    return (
        <>
            <Divider titlePlacement="start" plain className="!my-4">
                基础设置
            </Divider>
            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                <Form.Item
                    name="name"
                    label="名称"
                    rules={[
                        { required: true, whitespace: true, message: '请输入名称' },
                        { max: DEVICE_TYPE_NAME_MAX_LENGTH },
                    ]}
                >
                    <Input
                        placeholder="例如：温湿度传感器"
                        maxLength={DEVICE_TYPE_NAME_MAX_LENGTH}
                    />
                </Form.Item>
                <Form.Item name="enabled" label="启用" valuePropName="checked">
                    <Switch />
                </Form.Item>
                <Form.Item
                    name="remark"
                    label="备注"
                    className="sm:col-span-2"
                    rules={[{ max: DEVICE_TYPE_REMARK_MAX_LENGTH }]}
                >
                    <Input.TextArea
                        rows={2}
                        maxLength={DEVICE_TYPE_REMARK_MAX_LENGTH}
                        showCount
                        placeholder="选填，说明设备类型的用途"
                    />
                </Form.Item>
                {readInterval && (
                    <DeviceTypeSecondsItem
                        field="readInterval"
                        label="采集间隔"
                        tooltip="平台采集时控制读取频率；边缘采集时控制上报频率"
                        className={commandFastRead ? 'sm:col-span-2' : undefined}
                    />
                )}
                {commandFastRead && (
                    <>
                        <DeviceTypeSecondsItem
                            field="commandFastReadDuration"
                            label="写入后快读时长（0 关闭）"
                            tooltip="写入成功后按快读间隔加速读取的时长，0 关闭"
                        />
                        <DeviceTypeSecondsItem
                            field="commandFastReadInterval"
                            label="快读间隔"
                            tooltip="快读时长内的读取间隔"
                        />
                    </>
                )}
                <Form.Item
                    name="storagePolicy"
                    label="存储策略"
                    tooltip="每次上报：每条上报都写入历史；数据变化时：仅点位值变化时写入历史"
                    rules={[{ required: true, message: '请选择存储策略' }]}
                >
                    <Select options={STORAGE_POLICY_OPTIONS} />
                </Form.Item>
                <DeviceTypeSecondsItem
                    field="storageIntervalSeconds"
                    label="存储间隔（0 不限）"
                    tooltip="历史记录每 N 秒最多保存一条，0 不限；存储策略为“数据变化时”时还要求数据变化"
                />
            </div>
        </>
    );
}

export const REGISTER_TYPE_ORDER: Modbus.RegisterType[] = [
    'COIL',
    'DISCRETE_INPUT',
    'INPUT_REGISTER',
    'HOLDING_REGISTER',
];

export const REGISTER_TYPE_META: Record<
    Modbus.RegisterType,
    {
        label: string;
        color: string;
        prefix: string;
        short: string;
    }
> = {
    COIL: { label: '0X - 线圈 (Coil)', color: 'green', prefix: '0X', short: '0X' },
    DISCRETE_INPUT: {
        label: '1X - 离散输入 (Discrete Input)',
        color: 'blue',
        prefix: '1X',
        short: '1X',
    },
    INPUT_REGISTER: {
        label: '3X - 输入寄存器 (Input Register)',
        color: 'cyan',
        prefix: '3X',
        short: '3X',
    },
    HOLDING_REGISTER: {
        label: '4X - 保持寄存器 (Holding Register)',
        color: 'orange',
        prefix: '4X',
        short: '4X',
    },
};

const UNKNOWN_REGISTER_TYPE_META = {
    label: '未知寄存器类型',
    color: 'default',
    prefix: '',
    short: '?',
};

export const getRegisterTypeMeta = (value: unknown) => {
    const registerType = normalizeRegisterType(value);
    if (registerType) return REGISTER_TYPE_META[registerType];
    const suffix = typeof value === 'string' && value.trim() ? `（${value.trim()}）` : '';
    return { ...UNKNOWN_REGISTER_TYPE_META, label: `${UNKNOWN_REGISTER_TYPE_META.label}${suffix}` };
};

/** 编码类型列表 */
export const EncodeList: SL651.EncodeType[] = ['BCD', 'TIME_YYMMDDHHMMSS', 'JPEG', 'DICT', 'HEX'];

export const ByteOrderOptions: {
    value: Modbus.ByteOrder;
    label: string;
}[] = [
    { value: 'BIG_ENDIAN', label: 'Big-endian' },
    { value: 'LITTLE_ENDIAN', label: 'Little-endian' },
    { value: 'BIG_ENDIAN_BYTE_SWAP', label: 'Big-endian byte swap' },
    { value: 'LITTLE_ENDIAN_BYTE_SWAP', label: 'Little-endian byte swap' },
];

export const numericInputClassName = 'min-w-0 flex-1';
export const numericUnitClassName = 'pointer-events-none !w-20 text-center';

export const useFilterableGroupOptions = (groups: string[]) => {
    const [searchText, setSearchText] = useState('');
    const [showAllOnOpen, setShowAllOnOpen] = useState(false);
    const options = useMemo(
        () =>
            groups
                .map((value) => value.trim())
                .filter(Boolean)
                .sort((a, b) => a.localeCompare(b, 'zh-Hans-CN'))
                .map((value) => ({ value })),
        [groups]
    );
    const filteredOptions = useMemo(() => {
        if (showAllOnOpen || !searchText.trim()) {
            return options;
        }
        const keyword = searchText.trim().toLowerCase();
        return options.filter((option) => option.value.toLowerCase().includes(keyword));
    }, [options, searchText, showAllOnOpen]);
    return {
        options: filteredOptions,
        onOpenChange: (open: boolean) => {
            setShowAllOnOpen(open);
            if (!open) {
                setSearchText('');
            }
        },
        onSearch: (value: string) => {
            setSearchText(value);
            setShowAllOnOpen(false);
        },
    };
};

function useProtocolImportExport(protocol: Protocol.Type) {
    const { message } = App.useApp();
    const importConfigs = useProtocolConfigImport(protocol);
    const fileInputRef = useRef<HTMLInputElement | null>(null);
    const [exporting, setExporting] = useState(false);
    const [importing, setImporting] = useState(false);
    const exportConfigs = useCallback(async () => {
        setExporting(true);
        try {
            const exportData = await loadProtocolExportData(protocol);
            if (!exportData.length) {
                message.warning('没有可导出的配置');
                return;
            }
            const json = JSON.stringify(exportData, null, 2);
            const blob = new Blob([json], { type: 'application/json' });
            const url = URL.createObjectURL(blob);
            const date = new Date().toISOString().slice(0, 10).replace(/-/g, '');
            const a = document.createElement('a');
            a.href = url;
            a.download = `${protocol}_configs_${date}.json`;
            a.style.display = 'none';
            document.body.appendChild(a);
            a.click();
            a.remove();
            window.setTimeout(() => URL.revokeObjectURL(url), 1000);
            message.success(`已导出 ${exportData.length} 条配置`);
        } catch (error) {
            const reason = error instanceof Error ? error.message : '未知错误';
            message.error(`导出失败：${reason}`);
        } finally {
            setExporting(false);
        }
    }, [protocol, message]);
    const processImport = useCallback(
        async (file: File) => {
            setImporting(true);
            try {
                const text = await file.text();
                let items: Protocol.CreateDto[];
                try {
                    items = parseProtocolImport(text, protocol);
                } catch (error) {
                    message.error(error instanceof Error ? error.message : '未知错误');
                    return;
                }
                const result = await importConfigs(items);
                if (result.success === result.total) {
                    const renameInfo =
                        result.renamed.length > 0 ? `\n重命名：${result.renamed.join('、')}` : '';
                    message.success(`成功导入 ${result.success} 条配置${renameInfo}`);
                } else {
                    const failInfo = result.failed.map((f) => `${f.name}(${f.reason})`).join('、');
                    message.warning(
                        `导入完成：${result.success}/${result.total} 成功${failInfo ? `，失败：${failInfo}` : ''}`
                    );
                }
            } catch (error) {
                const reason = error instanceof Error ? error.message : '未知错误';
                message.error(`导入失败：${reason}`);
            } finally {
                setImporting(false);
                if (fileInputRef.current) fileInputRef.current.value = '';
            }
        },
        [protocol, message, importConfigs]
    );
    const triggerImport = useCallback(() => {
        if (!fileInputRef.current) {
            const input = document.createElement('input');
            input.type = 'file';
            input.accept = '.json';
            input.style.display = 'none';
            document.body.appendChild(input);
            fileInputRef.current = input;
        }
        fileInputRef.current.onchange = (event) => {
            const file = (event.target as HTMLInputElement).files?.[0];
            if (file) processImport(file);
        };
        fileInputRef.current.click();
    }, [processImport]);
    useEffect(() => {
        return () => {
            if (fileInputRef.current) {
                fileInputRef.current.remove();
                fileInputRef.current = null;
            }
        };
    }, []);
    return { exportConfigs, triggerImport, exporting, importing };
}

const EMPTY_PROTOCOL_ITEMS: Protocol.Item[] = [];
const EMPTY_DERIVED_POINTS: DerivedPoint[] = [];
const EMPTY_POINT_OPTIONS: { value: string; label: string }[] = [];

/** 协议配置页共享状态：权限、设备类型列表与选中项、保存删除和导入导出。 */
export function useProtocolConfigShell<P extends Protocol.Type>(protocol: P) {
    const { has } = usePermissions();
    const canQuery = has('iot:protocol:query');
    const canAdd = has('iot:protocol:add');
    const { data, isLoading, error, refetch } = useProtocolConfigList<P>(
        { protocol },
        { enabled: canQuery }
    );
    const types = (data ?? EMPTY_PROTOCOL_ITEMS) as Protocol.ItemFor<P>[];
    const saveMutation = useProtocolConfigSave();
    const deleteMutation = useProtocolConfigDelete();
    const transfer = useProtocolImportExport(protocol);
    // 用户选中的设备类型；未选中或已删除时默认第一个
    const [selectedTypeId, setSelectedTypeId] = useState<string>();
    const activeType = types.find((item) => item.id === selectedTypeId) ?? types[0];
    const deleteActiveType = async () => {
        if (!activeType) return;
        const index = types.indexOf(activeType);
        const nextType = types[index + 1] ?? types[index - 1];
        await deleteMutation.mutateAsync(activeType.id);
        setSelectedTypeId(nextType?.id);
    };
    return {
        canQuery,
        canAdd,
        canEdit: has('iot:protocol:edit'),
        canDelete: has('iot:protocol:delete'),
        canImport: has('iot:protocol:import') && canAdd,
        canExport: has('iot:protocol:export'),
        types,
        loading: isLoading,
        error,
        refetch,
        saveMutation,
        deleteMutation,
        transfer,
        activeType,
        selectType: setSelectedTypeId,
        deleteActiveType,
    };
}

export type ProtocolConfigShell<P extends Protocol.Type = Protocol.Type> = {
    canQuery: boolean;
    canAdd: boolean;
    canEdit: boolean;
    canDelete: boolean;
    canImport: boolean;
    canExport: boolean;
    types: Protocol.ItemFor<P>[];
    loading: boolean;
    error: Error | null;
    refetch: () => unknown;
    saveMutation: ReturnType<typeof useProtocolConfigSave>;
    deleteMutation: ReturnType<typeof useProtocolConfigDelete>;
    transfer: ReturnType<typeof useProtocolImportExport>;
    activeType: Protocol.ItemFor<P> | undefined;
    selectType: (id: string | undefined) => void;
    deleteActiveType: () => Promise<void>;
};

export interface NativePoint {
    id: string;
    name: string;
    group?: string;
}

type PointRow<T extends NativePoint> =
    | (T & { pointType: 'native' })
    | (DerivedPointValue & { pointType: 'derived' });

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
    editDerived: (point: DerivedPointValue) => void;
    minItemWidth: number;
    empty: ReactNode;
    /** 分组标题中原生点位的统计标签，如寄存器类型数量。 */
    nativeMeta?: (points: T[]) => ReactNode;
}

const DERIVED_KIND_LABELS: Record<DerivedPointValue['kind'], string> = {
    expression: '表达式 / 条件',
    average: '窗口平均值',
    minimum: '窗口最小值',
    maximum: '窗口最大值',
};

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
        const derived: DerivedPointValue[] = [];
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
    const renderDerived = (point: DerivedPointValue, dragHandle: ReactNode) => (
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

interface ProtocolConfigLayoutProps<P extends Protocol.Type = Protocol.Type> {
    shell: ProtocolConfigShell<P>;
    title: string;
    /** 设备类型列表中名称右侧的概要，如点位数量。 */
    typeSummary: (item: Protocol.ItemFor<P>) => ReactNode;
    onCreateType: () => void;
    onEditType: (item: Protocol.ItemFor<P>) => void;
    /** 选中设备类型后右侧卡片区的标题内容。 */
    heading: ReactNode;
    /** 卡片区的协议操作，排在“新增派生值”之前。 */
    actions?: ReactNode;
    /** 卡片区使用同一个派生值编辑入口，不再渲染独立列表。 */
    body: (editDerived: DerivedPointsEditorHandle['edit']) => ReactNode;
    /** 协议私有弹窗。 */
    children?: ReactNode;
}

/** 协议配置页外壳：左侧设备类型列表与操作，右侧分组配置卡片。 */
export function ProtocolConfigLayout<P extends Protocol.Type = Protocol.Type>({
    shell,
    title,
    typeSummary,
    onCreateType,
    onEditType,
    heading,
    actions,
    body,
    children,
}: ProtocolConfigLayoutProps<P>) {
    const { activeType, canEdit, saveMutation, transfer } = shell;
    const derivedEditor = useRef<DerivedPointsEditorHandle>(null);
    const expressionTest = useProtocolExpressionTest();
    const derivedPoints = useMemo(
        () => (activeType ? protocolDerivedPoints(activeType) : EMPTY_DERIVED_POINTS),
        [activeType]
    );
    const sourceOptions = useMemo(
        () => (activeType ? protocolPointOptions(activeType) : EMPTY_POINT_OPTIONS),
        [activeType]
    );
    if (!shell.canQuery || shell.error) {
        return (
            <PageContainer title={title}>
                <Result
                    status={shell.error ? 'error' : '403'}
                    title={shell.error ? '设备类型加载失败' : '无权访问'}
                    subTitle={shell.error?.message ?? '您没有权限访问此页面'}
                />
            </PageContainer>
        );
    }
    return (
        <PageContainer title={title}>
            <div className="flex h-full min-h-0 flex-col gap-3 overflow-hidden lg:flex-row lg:gap-0">
                <div className="h-48 min-h-0 shrink-0 lg:h-full lg:w-[272px] lg:pr-3">
                    <Card
                        title={<span className="whitespace-nowrap">设备类型</span>}
                        className="flex h-full min-h-0 flex-col overflow-hidden"
                        styles={{
                            header: { padding: '0 12px' },
                            body: { flex: 1, minHeight: 0, overflow: 'auto', padding: 10 },
                        }}
                        extra={
                            <Space size={4}>
                                {shell.canAdd && (
                                    <Button size="small" type="primary" onClick={onCreateType}>
                                        新增
                                    </Button>
                                )}
                                {canEdit && (
                                    <Tooltip title="编辑">
                                        <Button
                                            size="small"
                                            aria-label="编辑"
                                            icon={<EditOutlined />}
                                            disabled={!activeType}
                                            onClick={() => activeType && onEditType(activeType)}
                                        />
                                    </Tooltip>
                                )}
                                {shell.canDelete && (
                                    <Popconfirm
                                        title="确认删除该设备类型？"
                                        disabled={!activeType}
                                        onConfirm={shell.deleteActiveType}
                                    >
                                        <Tooltip title="删除">
                                            <Button
                                                size="small"
                                                danger
                                                aria-label="删除"
                                                icon={<DeleteOutlined />}
                                                disabled={!activeType}
                                                loading={shell.deleteMutation.isPending}
                                            />
                                        </Tooltip>
                                    </Popconfirm>
                                )}
                                {shell.canExport && (
                                    <Tooltip title="导出">
                                        <Button
                                            size="small"
                                            aria-label="导出"
                                            icon={<DownloadOutlined />}
                                            disabled={shell.loading || transfer.importing}
                                            loading={transfer.exporting}
                                            onClick={transfer.exportConfigs}
                                        />
                                    </Tooltip>
                                )}
                                {shell.canImport && (
                                    <Tooltip title="导入">
                                        <Button
                                            size="small"
                                            aria-label="导入"
                                            icon={<UploadOutlined />}
                                            disabled={transfer.exporting}
                                            loading={transfer.importing}
                                            onClick={transfer.triggerImport}
                                        />
                                    </Tooltip>
                                )}
                            </Space>
                        }
                    >
                        <DeviceTypeTree
                            items={shell.types}
                            loading={shell.loading}
                            selectedId={activeType?.id}
                            onSelect={shell.selectType}
                            summary={typeSummary}
                        />
                    </Card>
                </div>
                <div className="min-h-0 min-w-0 flex-1">
                    <Card
                        title={
                            <Flex justify="space-between" align="center" gap={8} wrap>
                                <div className="min-w-0 whitespace-normal">
                                    {activeType ? heading : '暂无设备类型'}
                                </div>
                                {activeType && (
                                    <Space wrap className="shrink-0">
                                        {actions}
                                        {canEdit && (
                                            <Button onClick={() => derivedEditor.current?.create()}>
                                                新增派生值
                                            </Button>
                                        )}
                                    </Space>
                                )}
                            </Flex>
                        }
                        className="flex h-full min-h-0 flex-col overflow-hidden"
                        styles={{
                            header: { flexShrink: 0 },
                            body: {
                                display: 'flex',
                                flexDirection: 'column',
                                flex: 1,
                                minHeight: 0,
                                overflow: 'auto',
                                padding: 16,
                            },
                        }}
                    >
                        {shell.loading ? (
                            <Skeleton active paragraph={{ rows: 6 }} />
                        ) : activeType ? (
                            <>
                                {body((point) => derivedEditor.current?.edit(point))}
                                <DerivedPointsEditor
                                    key={`derived-points:${activeType.id}`}
                                    ref={derivedEditor}
                                    points={derivedPoints}
                                    sourceOptions={sourceOptions}
                                    groups={protocolPointRows(activeType).map(
                                        (point) => point.group ?? ''
                                    )}
                                    editable={canEdit}
                                    saving={saveMutation.isPending}
                                    onSave={(points) => {
                                        const native = protocolPointRows(activeType);
                                        const config = activeType.config as DeviceTypeCommonConfig;
                                        return saveMutation.mutateAsync({
                                            id: activeType.id,
                                            config: {
                                                ...activeType.config,
                                                derivedPoints: points,
                                                pointOrder: orderPoints(
                                                    [...native, ...points],
                                                    config.pointOrder
                                                ).map((point) => point.id),
                                            },
                                        });
                                    }}
                                    validatePoint={derivedPointSchema.safeParse}
                                    validateExpression={validateProtocolExpression}
                                    testExpression={expressionTest.mutateAsync}
                                />
                            </>
                        ) : (
                            <Empty description="暂无设备类型，请先新增设备类型" />
                        )}
                    </Card>
                </div>
            </div>
            {children}
        </PageContainer>
    );
}
