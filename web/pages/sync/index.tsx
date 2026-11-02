import { PlusOutlined, ReloadOutlined } from '@ant-design/icons';
import type { FormInstance } from 'antd';
import {
    Alert,
    App,
    Button,
    Form,
    Input,
    InputNumber,
    Pagination,
    Result,
    Select,
    Space,
    Switch,
    Table,
    Tag,
    Tooltip,
    Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useEffect, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { FormulaEditor } from '@/components/formula_editor';
import { PageContainer } from '@/components/page_container';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { usePermission } from '@/hooks/use_permission';
import { formatDateTime } from '@/utils/date_time';
import { validateForm } from '@/utils/validation';
import { useDeviceOptions } from '../device/device.service';
import { useProtocolExpressionTest } from '../protocol/protocol.service';
import { SYNC_FORMULA_VARIABLES, syncRuleSchema } from './sync.schema';
import {
    useSyncPoints,
    useSyncRuleDelete,
    useSyncRuleList,
    useSyncRuleSave,
    validateSyncFormula,
} from './sync.service';
import type { Sync } from './sync.types';

const { Search } = Input;

const SYNC_STATUS_TAGS: Record<Sync.SyncStatus, { color: string; label: string }> = {
    IDLE: { color: 'default', label: '等待变化' },
    SUBMITTED: { color: 'processing', label: '已提交' },
    FAILED: { color: 'error', label: '同步失败' },
};
const COMMAND_STATUS_TAGS: Record<Sync.CommandStatus, { color: string; label: string }> = {
    ACCEPTED: { color: 'processing', label: '命令已受理' },
    DISPATCHING: { color: 'processing', label: '命令下发中' },
    AWAITING_RESULT: { color: 'processing', label: '等待执行结果' },
    SUCCEEDED: { color: 'success', label: '写入成功' },
    REJECTED: { color: 'error', label: '命令被拒绝' },
    UNKNOWN: { color: 'warning', label: '结果未知' },
    READBACK_MISMATCH: { color: 'warning', label: '回读不一致' },
    FAILED: { color: 'error', label: '写入失败' },
};
const DEFAULT_RULE_VALUES: Partial<Sync.RuleDto> = {
    expression: 'x',
    deadband: 0,
    lower_limit: null,
    upper_limit: null,
    status: 'enabled',
};
const EXPRESSION_HELP =
    'x 为源点位当前值；支持 + - * / %、比较运算、&& || !、if(条件, 值1, 值2)、min、max、abs、sqrt、round，输入时可补全。结果先按上下限截断，再按目标点位数据类型转换。';
const LIMIT_HELP = '可选；公式结果超出时截断为该值再写入，列表标记“已限幅”。留空表示不限。';
const DEADBAND_HELP = '源值为数值时，与上次同步值的差值超过死区才写入；0 表示任意变化都写入。';

type RuleFormValues = Partial<Sync.RuleDto>;

function toRuleDto(rule: Sync.RuleItem): Sync.RuleDto {
    return {
        name: rule.name,
        source_device_id: rule.source_device_id,
        source_point_id: rule.source_point_id,
        target_device_id: rule.target_device_id,
        target_point_id: rule.target_point_id,
        expression: rule.expression,
        deadband: rule.deadband,
        lower_limit: rule.lower_limit ?? null,
        upper_limit: rule.upper_limit ?? null,
        status: rule.status,
    };
}

/** 点位列表中缺少已保存点位时（点位被删除或不再可写）仍显示其名称，避免只剩 ID。 */
function toPointOptions(points: Sync.Point[], saved?: { id: string; name: string }) {
    const options: { value: string; label: string; point?: Sync.Point }[] = points.map((point) => ({
        value: point.id,
        label: point.name,
        point,
    }));
    if (saved && !points.some((point) => point.id === saved.id))
        options.unshift({ value: saved.id, label: saved.name });
    return options;
}
function renderPointOption(option: { label?: unknown; data: { point?: Sync.Point } }) {
    const point = option.data.point;
    return (
        <div className="flex items-center justify-between gap-2">
            <span className="truncate">{String(option.label ?? '')}</span>
            {point && (
                <span className="flex shrink-0 items-center gap-1 text-xs text-slate-500">
                    {point.data_type}
                    {point.unit ? ` · ${point.unit}` : ''}
                    {point.kind === 'derived' && <Tag className="m-0">派生</Tag>}
                </span>
            )}
        </div>
    );
}

/** 测试值预览：用与后台相同的求值器计算 x 的公式结果（不含上下限与类型转换）。 */
function FormulaPreview({ expression }: { expression?: string }) {
    const [sample, setSample] = useState<number | null>(null);
    const test = useProtocolExpressionTest();
    const { run: schedule, cancel } = useDebounceFn((formula: string, value: number) => {
        test.mutate({
            expression: formula,
            inputs: [{ alias: 'x', value }],
            unit: '',
            unitRules: [],
        });
    }, 300);
    const formula = expression?.trim() || 'x';
    const { reset } = test;
    useEffect(() => {
        if (sample === null) {
            cancel();
            reset();
            return;
        }
        schedule(formula, sample);
    }, [formula, sample, schedule, cancel, reset]);
    return (
        <div className="mb-4 flex flex-wrap items-center gap-2 text-sm">
            <label htmlFor="sync-formula-sample" className="text-slate-500">
                测试值 x =
            </label>
            <InputNumber
                id="sync-formula-sample"
                value={sample}
                onChange={(value) => setSample(typeof value === 'number' ? value : null)}
                className="w-40"
                placeholder="输入源值"
            />
            <span aria-live="polite">
                {sample === null ? (
                    <Typography.Text type="secondary">输入测试值预览公式结果</Typography.Text>
                ) : test.isPending ? (
                    <Typography.Text type="secondary">计算中…</Typography.Text>
                ) : test.isError ? (
                    <Typography.Text type="danger">{test.error.message}</Typography.Text>
                ) : test.data ? (
                    <Typography.Text>
                        公式结果：<Typography.Text code>{String(test.data.value)}</Typography.Text>
                    </Typography.Text>
                ) : null}
            </span>
        </div>
    );
}

function SyncRuleModal({
    open,
    editing,
    form,
    onClose,
}: {
    open: boolean;
    editing: Sync.RuleItem | null;
    form: FormInstance<RuleFormValues>;
    onClose: () => void;
}) {
    const save = useSyncRuleSave();
    const sourceDeviceId = Form.useWatch('source_device_id', form);
    const targetDeviceId = Form.useWatch('target_device_id', form);
    const expression = Form.useWatch('expression', form);
    const { data: devices = [], isLoading: devicesLoading } = useDeviceOptions({ enabled: open });
    const { data: sourcePoints = [], isFetching: sourcePointsLoading } = useSyncPoints(
        sourceDeviceId,
        { enabled: open }
    );
    const { data: targetPoints = [], isFetching: targetPointsLoading } = useSyncPoints(
        targetDeviceId,
        { enabled: open }
    );
    const sourceDeviceOptions = devices.map((device) => ({
        value: device.id,
        label: device.name,
    }));
    const targetDeviceOptions = devices.map((device) => ({
        value: device.id,
        label: device.name,
        disabled: device.can_command === false,
    }));
    const savedSource =
        editing && editing.source_device_id === sourceDeviceId
            ? { id: editing.source_point_id, name: editing.source_point_name }
            : undefined;
    const savedTarget =
        editing && editing.target_device_id === targetDeviceId
            ? { id: editing.target_point_id, name: editing.target_point_name }
            : undefined;
    const sourcePointOptions = toPointOptions(sourcePoints, savedSource);
    const targetPointOptions = toPointOptions(
        targetPoints.filter((point) => point.kind === 'native' && point.writable),
        savedTarget
    );

    const clearPointOfChangedDevice = (changed: RuleFormValues) => {
        if ('source_device_id' in changed) form.setFieldValue('source_point_id', undefined);
        if ('target_device_id' in changed) form.setFieldValue('target_point_id', undefined);
    };
    const submit = (values: RuleFormValues) => {
        const validated = validateForm(form, syncRuleSchema, values);
        if (!validated) return;
        save.mutate(editing ? { ...validated, id: editing.id } : validated, {
            onSuccess: onClose,
        });
    };

    return (
        <FormModal
            open={open}
            title={editing ? '编辑同步规则' : '新增同步规则'}
            onCancel={onClose}
            onOk={() => form.submit()}
            confirmLoading={save.isPending}
            destroyOnHidden
        >
            <Alert
                type="info"
                showIcon
                className="mb-4"
                title="源点位值变化时按公式计算并写入目标点位。写入经设备命令链路下发：目标设备需开启远程控制，操作人需具备目标设备的操作权限和源设备的查看权限。"
            />
            <Form
                form={form}
                layout="vertical"
                onFinish={submit}
                onValuesChange={clearPointOfChangedDevice}
            >
                <Form.Item label="规则名称" name="name" required>
                    <Input maxLength={128} placeholder="请输入规则名称" />
                </Form.Item>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="源设备" name="source_device_id" required>
                        <Select
                            showSearch
                            optionFilterProp="label"
                            options={sourceDeviceOptions}
                            loading={devicesLoading}
                            placeholder="选择源设备"
                        />
                    </Form.Item>
                    <Form.Item label="源点位" name="source_point_id" required>
                        <Select
                            showSearch
                            optionFilterProp="label"
                            options={sourcePointOptions}
                            optionRender={renderPointOption}
                            loading={sourcePointsLoading}
                            disabled={!sourceDeviceId}
                            placeholder={sourceDeviceId ? '选择源点位' : '请先选择源设备'}
                        />
                    </Form.Item>
                    <Form.Item label="目标设备" name="target_device_id" required>
                        <Select
                            showSearch
                            optionFilterProp="label"
                            options={targetDeviceOptions}
                            loading={devicesLoading}
                            placeholder="选择目标设备"
                        />
                    </Form.Item>
                    <Form.Item
                        label="目标点位"
                        name="target_point_id"
                        required
                        extra="仅列出可写的原生点位"
                    >
                        <Select
                            showSearch
                            optionFilterProp="label"
                            options={targetPointOptions}
                            optionRender={renderPointOption}
                            loading={targetPointsLoading}
                            disabled={!targetDeviceId}
                            placeholder={targetDeviceId ? '选择目标点位' : '请先选择目标设备'}
                        />
                    </Form.Item>
                </div>
                <Form.Item
                    label="公式"
                    name="expression"
                    extra={EXPRESSION_HELP}
                    rules={[
                        {
                            validator: async (_, value?: string) => {
                                if (value?.trim()) await validateSyncFormula(value.trim());
                            },
                        },
                    ]}
                    validateTrigger="onBlur"
                >
                    <FormulaEditor
                        label="公式"
                        variables={SYNC_FORMULA_VARIABLES}
                        placeholder="x"
                        validate={validateSyncFormula}
                    />
                </Form.Item>
                <FormulaPreview expression={expression} />
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="写入下限" name="lower_limit" extra={LIMIT_HELP}>
                        <InputNumber className="w-full" placeholder="不限" />
                    </Form.Item>
                    <Form.Item
                        label="写入上限"
                        name="upper_limit"
                        dependencies={['lower_limit']}
                        rules={[
                            ({ getFieldValue }) => ({
                                validator: async (_, upper?: number | null) => {
                                    const lower = getFieldValue('lower_limit') as number | null;
                                    if (lower != null && upper != null && lower > upper)
                                        throw new Error('写入上限不能小于下限');
                                },
                            }),
                        ]}
                    >
                        <InputNumber className="w-full" placeholder="不限" />
                    </Form.Item>
                    <Form.Item label="死区" name="deadband" extra={DEADBAND_HELP}>
                        <InputNumber min={0} className="w-full" />
                    </Form.Item>
                    <Form.Item
                        label="启用"
                        name="status"
                        valuePropName="checked"
                        getValueProps={(status?: Sync.Status) => ({
                            checked: status === 'enabled',
                        })}
                        normalize={(checked: boolean) => (checked ? 'enabled' : 'disabled')}
                    >
                        <Switch />
                    </Form.Item>
                </div>
            </Form>
        </FormModal>
    );
}

function SyncStateCell({ rule }: { rule: Sync.RuleItem }) {
    const syncTag = SYNC_STATUS_TAGS[rule.sync_status] ?? {
        color: 'default',
        label: rule.sync_status,
    };
    const commandTag = rule.command_status
        ? (COMMAND_STATUS_TAGS[rule.command_status] ?? {
              color: 'default',
              label: rule.command_status,
          })
        : undefined;
    const detail = [rule.sync_error, rule.command_reason].filter(Boolean).join('；');
    return (
        <div className="flex max-w-[260px] flex-col gap-1">
            <Space size={4} wrap>
                <Tag color={syncTag.color} className="m-0">
                    {syncTag.label}
                </Tag>
                {rule.clamped && (
                    <Tooltip title="公式结果超出写入上下限，已截断后写入">
                        <Tag color="warning" className="m-0">
                            已限幅
                        </Tag>
                    </Tooltip>
                )}
                {commandTag && (
                    <Tooltip title={rule.command_id ? `命令 ID：${rule.command_id}` : undefined}>
                        <Tag color={commandTag.color} className="m-0">
                            {commandTag.label}
                        </Tag>
                    </Tooltip>
                )}
            </Space>
            {detail && (
                <Typography.Text type="danger" className="text-xs" ellipsis={{ tooltip: detail }}>
                    {detail}
                </Typography.Text>
            )}
        </div>
    );
}

export function SyncPage() {
    const [keyword, setKeyword] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 20 });
    const [editing, setEditing] = useState<Sync.RuleItem | null>(null);
    const [open, setOpen] = useState(false);
    const [form] = Form.useForm<RuleFormValues>();
    const { modal } = App.useApp();
    const canQuery = usePermission('iot:sync:query');
    const canAdd = usePermission('iot:sync:add');
    const canEdit = usePermission('iot:sync:edit');
    const canDelete = usePermission('iot:sync:delete');
    const { run: search } = useDebounceFn((value: string) => {
        setKeyword(value.trim());
        setPagination((current) => ({ ...current, page: 1 }));
    }, 300);
    const { data, isLoading, isFetching, refetch } = useSyncRuleList(
        { ...pagination, keyword: keyword || undefined },
        { enabled: canQuery }
    );
    const toggle = useSyncRuleSave();
    const remove = useSyncRuleDelete();

    const showCreate = () => {
        setEditing(null);
        form.resetFields();
        form.setFieldsValue(DEFAULT_RULE_VALUES);
        setOpen(true);
    };
    const showEdit = (rule: Sync.RuleItem) => {
        setEditing(rule);
        form.resetFields();
        form.setFieldsValue(toRuleDto(rule));
        setOpen(true);
    };
    const toggleStatus = (rule: Sync.RuleItem, enabled: boolean) => {
        toggle.mutate({
            ...toRuleDto(rule),
            status: enabled ? 'enabled' : 'disabled',
            id: rule.id,
        });
    };
    const confirmDelete = (rule: Sync.RuleItem) => {
        modal.confirm({
            title: `确认删除同步规则「${rule.name}」吗？`,
            content: '删除后源点位变化将不再写入目标点位。',
            okButtonProps: { danger: true },
            onOk: () => remove.mutateAsync(rule.id),
        });
    };

    if (!canQuery) {
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询数据同步的权限，请联系管理员"
                />
            </PageContainer>
        );
    }

    const columns: ColumnsType<Sync.RuleItem> = [
        { title: '名称', dataIndex: 'name', width: 160, ellipsis: true },
        {
            title: '源',
            key: 'source',
            width: 220,
            render: (_, rule) => `${rule.source_device_name}.${rule.source_point_name}`,
        },
        {
            title: '目标',
            key: 'target',
            width: 220,
            render: (_, rule) => `${rule.target_device_name}.${rule.target_point_name}`,
        },
        {
            title: '公式',
            dataIndex: 'expression',
            width: 160,
            ellipsis: true,
            render: (value: string) => <code>{value}</code>,
        },
        {
            title: '上下限',
            key: 'limits',
            width: 140,
            render: (_, rule) =>
                rule.lower_limit === undefined && rule.upper_limit === undefined
                    ? '不限'
                    : `${rule.lower_limit ?? '-∞'} ~ ${rule.upper_limit ?? '+∞'}`,
        },
        { title: '死区', dataIndex: 'deadband', width: 80 },
        {
            title: '启用',
            dataIndex: 'status',
            width: 80,
            render: (status: Sync.Status, rule) => (
                <Switch
                    size="small"
                    checked={status === 'enabled'}
                    disabled={!canEdit}
                    loading={toggle.isPending && toggle.variables?.id === rule.id}
                    onChange={(checked) => toggleStatus(rule, checked)}
                />
            ),
        },
        {
            title: '最后同步',
            key: 'last_synced',
            width: 220,
            render: (_, rule) => (
                <Tooltip
                    title={
                        rule.last_observed_at
                            ? `最近源值变化：${formatDateTime(rule.last_observed_at)}`
                            : undefined
                    }
                >
                    <div className="flex flex-col">
                        <span>
                            {rule.last_source_value ?? '--'} → {rule.last_target_value ?? '--'}
                        </span>
                        <span className="text-xs text-slate-500">
                            {formatDateTime(rule.last_synced_at)}
                        </span>
                    </div>
                </Tooltip>
            ),
        },
        {
            title: '状态',
            key: 'sync_status',
            width: 240,
            render: (_, rule) => <SyncStateCell rule={rule} />,
        },
        {
            title: '操作',
            key: 'actions',
            width: 130,
            fixed: 'right',
            render: (_, rule) => (
                <Space size={0}>
                    {canEdit && (
                        <Button type="link" onClick={() => showEdit(rule)}>
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button type="link" danger onClick={() => confirmDelete(rule)}>
                            删除
                        </Button>
                    )}
                </Space>
            ),
        },
    ];

    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-3">
                    <div>
                        <h2 className="m-0 text-lg font-semibold text-slate-900">数据同步</h2>
                        <p className="m-0 mt-1 text-xs text-slate-500">
                            源点位值变化时按公式写入目标设备点位
                        </p>
                    </div>
                    <Space wrap>
                        <Search
                            allowClear
                            placeholder="搜索规则名称"
                            onChange={(event) => search(event.target.value)}
                            onSearch={search}
                            className="w-[240px]"
                        />
                        <Button
                            icon={<ReloadOutlined />}
                            loading={isFetching && !isLoading}
                            onClick={() => refetch()}
                        >
                            刷新
                        </Button>
                        {canAdd && (
                            <Button type="primary" icon={<PlusOutlined />} onClick={showCreate}>
                                新增
                            </Button>
                        )}
                    </Space>
                </div>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={data?.total || 0}
                        showSizeChanger
                        showTotal={(total) => `共 ${total} 条`}
                        onChange={(page, pageSize) => setPagination({ page, pageSize })}
                    />
                </div>
            }
        >
            <Table<Sync.RuleItem>
                rowKey="id"
                columns={columns}
                dataSource={data?.list || []}
                loading={isLoading}
                pagination={false}
                size="middle"
                sticky
                scroll={{ x: 'max-content', y: 'calc(100vh - 280px)' }}
            />
            <SyncRuleModal
                open={open}
                editing={editing}
                form={form}
                onClose={() => setOpen(false)}
            />
        </PageContainer>
    );
}

export default SyncPage;
