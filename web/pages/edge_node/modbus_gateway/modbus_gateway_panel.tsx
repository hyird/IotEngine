import { Button } from '@heroui/react/button';
import { useContext, useMemo, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { SortableGroupHandle, SortableGroupList } from '@/components/sortable_group_list';
import { Switch } from '@/components/ui/choice';
import type { ColumnsType } from '@/components/ui/data_table';
import { EmptyState, Notice, Skeleton } from '@/components/ui/feedback';
import { Field, Form, useForm } from '@/components/ui/form';
import { NumberInput } from '@/components/ui/input';
import { Tooltip } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import {
    EDGE_ACTION_MODAL_Z_INDEX,
    EdgeDetailTableStickyContext,
} from '../detail/edge_detail_context';
import { modbusGatewaySchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import {
    isGatewayUpgradeError,
    useConfigureModbusGateway,
    useModbusGateway,
    useModbusGatewayPoints,
    useReorderModbusGateway,
} from './modbus_gateway.service';

const gatewayValueTypes: Record<number, string> = {
    0: '未知',
    2: 'Bool',
    3: 'Int64',
    4: 'UInt64',
    5: 'Double',
    6: 'Int16',
    7: 'UInt16',
    8: 'Int32',
    9: 'UInt32',
    10: 'Float32',
};

function gatewayRegisterLayout(point: Edge.ModbusGatewayPoint) {
    if (point.registerType)
        return {
            prefix: point.registerType === 'DISCRETE_INPUT' ? '1X' : '4X',
            address: point.valueAddress,
            quantity: point.valueWords,
        };
    return { prefix: '4X', address: point.address + 2, quantity: 4 };
}

const gatewayMappingStates: Record<string, string> = {
    active: '已映射',
    disabled: '点位已停用',
    gateway_disabled: '网关已关闭',
    unsupported: '暂不支持映射',
    unmapped: '尚未分配',
    listener_error: '监听异常',
};

type GatewaySortRow = Edge.ModbusGatewayPoint & {
    id: string;
    sortable: boolean;
    addressPending?: boolean;
};

const modbusGatewayColumns: ColumnsType<GatewaySortRow> = [
    {
        title: '点位',
        dataIndex: 'name',
        render: (name, point) => (
            <div>
                <div>{name || point.elementId}</div>
                <div className="break-all text-xs text-muted">{point.elementId}</div>
            </div>
        ),
    },
    {
        title: '设备',
        dataIndex: 'deviceName',
        render: (name, point) => <Tooltip title={point.deviceId}>{name || point.deviceId}</Tooltip>,
    },
    {
        title: '映射状态',
        dataIndex: 'state',
        render: (value) => (
            <StatusChip
                color={
                    value === 'active'
                        ? 'success'
                        : value === 'listener_error'
                          ? 'error'
                          : value === 'unsupported'
                            ? 'warning'
                            : 'default'
                }
            >
                {gatewayMappingStates[value] ?? value}
            </StatusChip>
        ),
    },
    {
        title: '数据类型',
        dataIndex: 'valueType',
        render: (value, point) =>
            point.state === 'unsupported' || !point.hasMapping
                ? '-'
                : (gatewayValueTypes[value] ?? '不支持'),
    },
    {
        title: '地址',
        render: (_, point) =>
            point.hasMapping && point.state !== 'unsupported'
                ? point.addressPending
                    ? '待确认'
                    : `${gatewayRegisterLayout(point).prefix}${gatewayRegisterLayout(point).address}`
                : '-',
    },
    {
        title: '寄存器个数',
        render: (_, point) =>
            point.hasMapping && point.state !== 'unsupported'
                ? gatewayRegisterLayout(point).quantity
                : '-',
    },
    {
        title: '值',
        dataIndex: 'value',
        render: (value: string, point) => {
            if (!value) return '-';
            if (point.valueType !== 5 && point.valueType !== 10) return value;
            const numeric = Number(value);
            return Number.isFinite(numeric) ? numeric.toFixed(2) : value;
        },
    },
    { title: '单位', dataIndex: 'unit', render: (value) => value || '-' },
    { title: '源协议', dataIndex: 'sourceProtocol' },
    { title: '源地址 / 通道', dataIndex: 'sourceAddress' },
    {
        title: '源数据类型',
        dataIndex: 'sourceType',
        render: (value: string) =>
            value.replace(/[A-Z]+/g, (word) =>
                word === 'UINT' ? 'UInt' : word[0] + word.slice(1).toLowerCase()
            ),
    },
    {
        title: '源允许写入',
        dataIndex: 'writable',
        render: (value) => (value ? '是' : '否'),
    },
];

const gatewayPointSortable = (point: Edge.ModbusGatewayPoint) =>
    point.hasMapping && point.state === 'active';

type GatewayRegisterGroup = 'holding' | 'discrete' | 'unmapped';
const gatewayRegisterGroup = (point: Edge.ModbusGatewayPoint): GatewayRegisterGroup =>
    !point.hasMapping || point.state === 'unsupported'
        ? 'unmapped'
        : point.registerType === 'DISCRETE_INPUT'
          ? 'discrete'
          : 'holding';

const gatewayRegisterGroups = [
    { key: 'discrete', label: '1X 离散输入', color: 'blue' },
    { key: 'holding', label: '4X 保持寄存器', color: 'orange' },
    { key: 'unmapped', label: '未映射点位', color: 'default' },
] as const;

export function ModbusGatewayPanel({ node, canConfig }: { node: Edge.Node; canConfig: boolean }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const canEdit = canConfig && node.capability.modbusGatewayConfig === true;
    const query = useModbusGateway(node.id, node.status.online);
    const save = useConfigureModbusGateway(node.id);
    const reorder = useReorderModbusGateway(node.id);
    const points = useModbusGatewayPoints(
        node.id,
        node.status.config?.activeVersion ?? 0,
        node.status.online && query.isSuccess
    );
    const [orderPreview, setOrderPreview] = useState<{
        nodeId: string;
        digest: string;
        readAt: number;
        rows: GatewaySortRow[];
    }>();
    const mappingRows = useMemo(
        () =>
            [...(points.data?.list ?? [])]
                .sort((a, b) =>
                    a.hasMapping !== b.hasMapping
                        ? a.hasMapping
                            ? -1
                            : 1
                        : a.hasMapping
                          ? a.address - b.address
                          : 0
                )
                .map((point) => ({
                    ...point,
                    id: `${point.deviceId}:${point.elementId}`,
                    sortable: gatewayPointSortable(point),
                })),
        [points.data]
    );
    const rows =
        orderPreview?.nodeId === node.id &&
        orderPreview.digest === points.data?.mappingDigest &&
        orderPreview.readAt === points.dataUpdatedAt
            ? orderPreview.rows
            : mappingRows;
    const canSort =
        canEdit &&
        node.status.online &&
        query.data?.enabled &&
        points.data?.orderSupported &&
        !save.isPending &&
        !reorder.isPending &&
        !points.isFetching &&
        !query.isFetching &&
        !points.isError &&
        !query.isError &&
        !reorder.isError;
    const registerGroups = useMemo(
        () =>
            gatewayRegisterGroups
                .map((group) => ({
                    ...group,
                    rows: rows.filter((point) => gatewayRegisterGroup(point) === group.key),
                }))
                .filter((group) => group.rows.length > 0),
        [rows]
    );
    const columns = useMemo<ColumnsType<GatewaySortRow>>(
        () =>
            canEdit
                ? [
                      {
                          title: '排序',
                          key: 'sort',
                          fixed: 'left',
                          render: () => <SortableGroupHandle />,
                      },
                      ...modbusGatewayColumns,
                  ]
                : modbusGatewayColumns,
        [canEdit]
    );
    async function savePointOrder(group: GatewayRegisterGroup, next: GatewaySortRow[]) {
        if (!canSort || !points.data) return;
        const source = mappingRows.filter((point) => gatewayRegisterGroup(point) === group);
        const active = source.filter(gatewayPointSortable);
        const desired = next.filter(gatewayPointSortable);
        if (
            desired.length !== active.length ||
            desired.some((point) => gatewayRegisterGroup(point) !== group)
        )
            return;
        if (desired.length < 2 || desired.every((point, index) => point.id === active[index]?.id))
            return;
        let index = 0;
        const reorderedGroup = source.map((point) => {
            if (!gatewayPointSortable(point)) return point;
            return { ...desired[index++], addressPending: true };
        });
        let groupIndex = 0;
        const reordered = mappingRows.map((point) =>
            gatewayRegisterGroup(point) === group ? reorderedGroup[groupIndex++] : point
        );
        setOrderPreview({
            nodeId: node.id,
            digest: points.data.mappingDigest,
            readAt: points.dataUpdatedAt,
            rows: reordered,
        });
        try {
            await reorder.mutateAsync({
                expectedDigest: points.data.mappingDigest,
                addresses: desired.map((point) => point.address),
            });
        } catch (error) {
            setOrderPreview(undefined);
            if (isGatewayUpgradeError(error)) return;
            throw error;
        }
    }
    async function refreshGateway() {
        const result = await query.refetch();
        if (!result.error) {
            const mapping = await points.refetch({ cancelRefetch: false });
            if (!mapping.error) {
                reorder.reset();
                setOrderPreview(undefined);
            }
        }
    }
    const [open, setOpen] = useState(false);
    const [form] = useForm<Edge.ModbusGateway>();
    const options = (node.networks ?? [])
        .filter((item) => modbusGatewaySchema.shape.interfaceName.safeParse(item.name).success)
        .map((item) => ({ value: item.name, label: item.name }));
    const needsConfigUpgrade =
        !node.capability.modbusGatewayConfig || isGatewayUpgradeError(save.error);
    if (isGatewayUpgradeError(query.error))
        return <Notice type="info" title="请升级节点固件" role="status" showIcon />;
    return (
        <div className="flex min-w-0 w-full flex-col gap-4">
            <section aria-label="Modbus TCP 网关配置摘要与操作" className="min-w-0">
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-3 min-w-0">
                        <strong>Modbus TCP 网关</strong>
                        {query.data && (
                            <>
                                <span>
                                    {(!node.status.online || query.isError) && '上次读取：'}
                                    {query.data.enabled ? (
                                        <StatusChip color="success" className="m-0">
                                            已启用
                                        </StatusChip>
                                    ) : (
                                        <StatusChip className="m-0">已关闭</StatusChip>
                                    )}
                                </span>
                                <span>
                                    逻辑接口：{query.data.interfaceName || '未配置'}:
                                    {query.data.port}
                                </span>
                                <span>从站 ID：{query.data.unitId}</span>
                            </>
                        )}
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-2 shrink-0">
                        <Button
                            variant="outline"
                            isDisabled={!node.status.online || save.isPending || reorder.isPending}
                            isPending={query.isFetching}
                            onPress={() => void refreshGateway()}
                        >
                            读取当前配置
                        </Button>
                        {canConfig && !needsConfigUpgrade && (
                            <Button
                                isDisabled={
                                    !node.status.online ||
                                    !query.data ||
                                    query.isFetching ||
                                    query.isError ||
                                    reorder.isPending
                                }
                                onPress={() => {
                                    if (query.data) {
                                        save.reset();
                                        form.resetFields();
                                        form.setFieldsValue({
                                            ...query.data,
                                            interfaceName: options.some(
                                                (item) => item.value === query.data?.interfaceName
                                            )
                                                ? query.data.interfaceName
                                                : undefined,
                                        });
                                        setOpen(true);
                                    }
                                }}
                            >
                                配置网关
                            </Button>
                        )}
                    </div>
                </div>
            </section>
            {canConfig && needsConfigUpgrade && (
                <Notice type="info" title="请升级节点固件" role="status" showIcon />
            )}
            {!node.status.online && (
                <Notice type="warning" title="节点离线，连接恢复后可读取和配置网关。" showIcon />
            )}
            {query.error && (
                <Notice
                    type="error"
                    title="无法读取网关配置"
                    description={query.error.message}
                    showIcon
                />
            )}
            {query.isPending && node.status.online && <Skeleton />}
            <div className="flex flex-wrap items-center justify-between gap-2">
                <strong>
                    点位映射
                    {!node.status.online || query.isError || points.isError ? ' · 上次读取' : ''}
                    {points.data && (
                        <span className="ms-2 font-normal">共 {points.data.total} 个点位</span>
                    )}
                </strong>
                <span>
                    {points.dataUpdatedAt > 0
                        ? `读取于 ${formatDateTime(points.dataUpdatedAt)}`
                        : ''}
                </span>
            </div>
            {[points.error, reorder.error].some(isGatewayUpgradeError) && (
                <Notice type="info" title="请升级节点固件" role="status" showIcon />
            )}
            {points.error && !isGatewayUpgradeError(points.error) && (
                <Notice
                    type="error"
                    title="映射表读取失败"
                    description={points.error.message}
                    showIcon
                />
            )}
            {reorder.error && !isGatewayUpgradeError(reorder.error) && (
                <Notice
                    type="error"
                    showIcon
                    title="排序结果待确认"
                    description={`${reorder.error.message}；请读取当前配置确认映射后重试。`}
                />
            )}
            {points.isPending && node.status.online && query.isSuccess ? (
                <Skeleton />
            ) : registerGroups.length === 0 ? (
                <EmptyState
                    description={
                        node.status.online && query.isSuccess
                            ? '节点尚未收到当前平台的点位配置'
                            : '读取节点后查看映射表'
                    }
                />
            ) : (
                registerGroups.map((group) => (
                    <section key={group.key} aria-label={group.label} className="min-w-0">
                        <div className="flex items-center gap-2 mb-2">
                            <StatusChip color={group.color}>{group.label}</StatusChip>
                            <span>{group.rows.length} 个点位</span>
                        </div>
                        <SortableGroupList<GatewaySortRow>
                            items={group.rows}
                            disabled={
                                !canSort ||
                                group.key === 'unmapped' ||
                                group.rows.filter(gatewayPointSortable).length < 2
                            }
                            onReorder={(next) => savePointOrder(group.key, next)}
                            table={{
                                size: 'small',
                                tableLayout: 'auto',
                                className: '[&_td]:whitespace-nowrap [&_th]:whitespace-nowrap',
                                loading: points.isFetching || reorder.isPending,
                                columns,
                                sticky: detailTableSticky,
                                scroll: { x: 'max-content' },
                                pagination: false,
                            }}
                        />
                    </section>
                ))
            )}
            <FormModal
                open={open}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                title="Modbus 网关配置"
                onCancel={() => {
                    if (!save.isPending) setOpen(false);
                }}
                afterClose={() => form.resetFields()}
                onOk={() => form.submit()}
                confirmLoading={save.isPending}
                okButtonProps={{
                    disabled:
                        !canEdit || needsConfigUpgrade || !node.status.online || query.isError,
                }}
                okText="保存并下发"
                cancelButtonProps={{ disabled: save.isPending }}
                closable={!save.isPending}
                mask={{ closable: !save.isPending }}
            >
                <Form
                    form={form}
                    initialValues={{ unitId: 1 }}
                    disabled={
                        save.isPending ||
                        !canEdit ||
                        needsConfigUpgrade ||
                        !node.status.online ||
                        query.isError
                    }
                    onFinish={(values) => {
                        if (!canEdit || needsConfigUpgrade || !node.status.online || query.isError)
                            return;
                        const parsed = modbusGatewaySchema.safeParse(values);
                        if (!parsed.success) {
                            form.setFields(
                                parsed.error.issues.map((issue) => ({
                                    name: issue.path[0] as keyof Edge.ModbusGateway,
                                    errors: [issue.message],
                                }))
                            );
                            return;
                        }
                        save.mutate(parsed.data, { onSuccess: () => setOpen(false) });
                    }}
                >
                    {needsConfigUpgrade && (
                        <Notice
                            className="mb-3"
                            type="info"
                            title="请升级节点固件"
                            role="status"
                            showIcon
                        />
                    )}
                    {save.error && !isGatewayUpgradeError(save.error) && (
                        <Notice
                            className="mb-3"
                            type="error"
                            title="网关配置未应用"
                            description={save.error.message}
                            showIcon
                        />
                    )}
                    <Field name="enabled" label="启用 Modbus TCP 网关" valuePropName="checked">
                        <Switch />
                    </Field>
                    <Field
                        name="interfaceName"
                        label="监听接口"
                        rules={[
                            { required: true, message: '请选择监听接口' },
                            {
                                validator: (_, value) =>
                                    options.some((item) => item.value === value)
                                        ? Promise.resolve()
                                        : Promise.reject(new Error('请选择节点已有的逻辑接口')),
                            },
                        ]}
                    >
                        <Select options={options} showSearch />
                    </Field>
                    <Field
                        name="port"
                        label="监听端口"
                        rules={[
                            { required: true, message: '请输入监听端口' },
                            {
                                type: 'integer',
                                min: 1,
                                max: 65535,
                                message: '端口必须在 1–65535 之间',
                            },
                        ]}
                    >
                        <NumberInput min={1} max={65535} precision={0} className="w-full" />
                    </Field>
                    <Field
                        name="unitId"
                        label="从站 ID"
                        rules={[
                            { required: true, message: '请输入从站 ID' },
                            {
                                type: 'integer',
                                min: 1,
                                max: 247,
                                message: '从站 ID 必须在 1–247 之间',
                            },
                        ]}
                    >
                        <NumberInput
                            min={1}
                            max={247}
                            step={1}
                            inputMode="numeric"
                            className="w-full"
                        />
                    </Field>
                    <Notice type="warning" title="修改配置会断开现有连接" showIcon />
                </Form>
            </FormModal>
        </div>
    );
}
