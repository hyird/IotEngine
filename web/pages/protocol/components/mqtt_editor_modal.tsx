import {
    Alert,
    App,
    AutoComplete,
    Button,
    Checkbox,
    Collapse,
    Divider,
    Empty,
    Form,
    Input,
    Popconfirm,
    Select,
    Space,
    Switch,
    Table,
    Tabs,
    Tooltip,
} from 'antd';
import type { ChangeEvent, SyntheticEvent } from 'react';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { JsonEditor } from '@/components/json_editor';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import {
    compileMqttTemplate,
    formatMqttTemplate,
    mqttCommandPoints,
    mqttTemplateDraft,
} from '../protocol.schema';
import { getDeviceTypeBasicFormValues, useMqttPayloadPreview } from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_DEFAULTS,
    type DeviceTypeBasicFormValues,
    type MqttCommandMessage,
    type MqttConfig,
    type MqttPoint,
    type MqttPreviewResult,
    type MqttTemplateDraft,
    type Protocol,
} from '../protocol.types';
import {
    DeviceTypeBasicSettings,
    FormListCards,
    useFilterableGroupOptions,
} from './protocol_config_layout';

export const MQTT_POINT_TYPES = [
    { value: 'DOUBLE', label: '数值' },
    { value: 'BOOL', label: '布尔' },
    { value: 'STRING', label: '文本' },
];

const EMPTY_MQTT_POINTS: MqttPoint[] = [];
const EMPTY_MQTT_COMMANDS: MqttCommandMessage[] = [];
const EMPTY_MQTT_PROPERTIES: NonNullable<MqttTemplateDraft['parameters']> = [];
const EMPTY_MQTT_REPORTS: NonNullable<MqttTemplateDraft['reports']> = [];

export interface MqttEditorSeed {
    editing?: Protocol.ItemFor<'MQTT'>;
    draft: MqttTemplateDraft;
    initialTab: string;
    pointId?: string;
}

export function buildMqttEditorSeed(
    item?: Protocol.ItemFor<'MQTT'>,
    initialTab = 'points',
    pointId?: string
): MqttEditorSeed {
    const draft: MqttTemplateDraft = item
        ? mqttTemplateDraft(item.config)
        : {
              topic: '',
              reportTemplate: '{}',
              parameters: [],
              commands: [],
              storagePolicy: DEVICE_TYPE_BASIC_DEFAULTS.storagePolicy,
              timeSource: 'received',
              timeFormat: 'unix_ms',
              qos: 1,
              points: [],
          };
    if (item) draft.points = compileMqttTemplate(draft).points;
    if (!draft.commands) {
        draft.commands =
            draft.commandTopic && draft.commandTemplate
                ? [
                      {
                          id: crypto.randomUUID(),
                          name: '控制消息',
                          topic: draft.commandTopic,
                          template: draft.commandTemplate,
                          requiredPointIds: [],
                      },
                  ]
                : [];
        // 旧模板数组占位符本来就必须提供；迁移时保留这一约束。
        for (const command of draft.commands) {
            const findArrayPoints = (value: unknown): void => {
                if (Array.isArray(value))
                    value.forEach((child) => {
                        if (typeof child === 'string' && child.startsWith('$point:')) {
                            const point = draft.points.find((p) => p.name === child.slice(7));
                            if (point && !command.requiredPointIds.includes(point.id))
                                command.requiredPointIds.push(point.id);
                        }
                        findArrayPoints(child);
                    });
                else if (value && typeof value === 'object')
                    Object.values(value).forEach(findArrayPoints);
            };
            findArrayPoints(JSON.parse(command.template));
        }
        draft.commandTopic = '';
        draft.commandTemplate = '';
    }
    draft.reports ??= [
        {
            id: crypto.randomUUID(),
            name: '上报消息',
            topic: draft.topic,
            reportTemplate: draft.reportTemplate,
            qos: draft.qos,
            timeFormat: draft.timeFormat,
            timeSource: draft.timeSource,
        },
    ];
    return { editing: item, draft, initialTab, pointId };
}

function MqttMessageInput({
    value = '',
    onChange,
    points,
    properties,
    label,
    topic = false,
    report = false,
}: {
    value?: string;
    onChange?: (value: string) => void;
    points: readonly MqttPoint[];
    properties: NonNullable<MqttTemplateDraft['parameters']>;
    label: string;
    topic?: boolean;
    report?: boolean;
}) {
    const selection = useRef<[number, number] | null>(null);
    const options = [
        ...(report && !topic ? [{ label: '数据时间：$time', value: '"$time"' }] : []),
        ...properties
            .filter((property) => property.name.trim())
            .map((property) => ({
                label: `固有属性：${property.name}`,
                value: topic
                    ? `{param:${property.name}}`
                    : JSON.stringify(`$param:${property.name}`),
            })),
        ...(topic && report
            ? []
            : points
                  .filter((point) => point.name.trim())
                  .map((point) => ({
                      label: point.name,
                      value: topic
                          ? `{point:${point.name}}`
                          : JSON.stringify(`$point:${point.name}`),
                  }))),
    ];
    const input = {
        value,
        'aria-label': label,
        spellCheck: false,
        onChange: (event: ChangeEvent<HTMLInputElement | HTMLTextAreaElement>) =>
            onChange?.(event.target.value),
        onSelect: (event: SyntheticEvent<HTMLInputElement | HTMLTextAreaElement>) => {
            const target = event.currentTarget;
            selection.current = [
                target.selectionStart ?? value.length,
                target.selectionEnd ?? value.length,
            ];
        },
    };
    return (
        <div>
            {topic ? (
                <Input {...input} maxLength={1024} />
            ) : (
                <JsonEditor
                    value={value}
                    onChange={onChange}
                    label={label}
                    format={formatMqttTemplate}
                    onSelectionChange={(from, to) => {
                        selection.current = [from, to];
                    }}
                />
            )}
            <Select<string>
                className="mt-2 w-full"
                aria-label={`${label}插入属性`}
                placeholder="在光标处插入用户定义的属性"
                value={undefined}
                options={options}
                onSelect={(token: string) => {
                    const [start, end] = selection.current ?? [value.length, value.length];
                    onChange?.(value.slice(0, start) + token + value.slice(end));
                    selection.current = [start + token.length, start + token.length];
                }}
            />
        </div>
    );
}

interface MqttEditorModalProps {
    open: boolean;
    seed?: MqttEditorSeed;
    canEdit: boolean;
    saving: boolean;
    onCancel: () => void;
    afterClose: () => void;
    onSave: (payload: {
        id?: string;
        name: string;
        enabled: boolean;
        remark?: string;
        config: MqttConfig;
    }) => Promise<void>;
}

export function MqttEditorModal({
    open,
    seed,
    canEdit,
    saving,
    onCancel,
    afterClose,
    onSave,
}: MqttEditorModalProps) {
    const { message } = App.useApp();
    const payloadPreview = useMqttPayloadPreview();
    const [tab, setTab] = useState('points');
    const [expandedPoints, setExpandedPoints] = useState<string[]>([]);
    const [form] = Form.useForm<MqttTemplateDraft & DeviceTypeBasicFormValues>();
    const prevOpen = useRef(false);
    const points: MqttPoint[] =
        Form.useWatch('points', { form, preserve: true }) ?? EMPTY_MQTT_POINTS;
    const groupNames = useMemo(
        () => [...new Set(points.map((point) => normalizeGroupName(point.group)).filter(Boolean))],
        [points]
    );
    const groupOptions = useFilterableGroupOptions(groupNames);
    const commands: MqttCommandMessage[] =
        Form.useWatch('commands', { form, preserve: true }) ?? EMPTY_MQTT_COMMANDS;
    const properties: NonNullable<MqttTemplateDraft['parameters']> =
        Form.useWatch('parameters', { form, preserve: true }) ?? EMPTY_MQTT_PROPERTIES;
    const reports: NonNullable<MqttTemplateDraft['reports']> =
        Form.useWatch('reports', { form, preserve: true }) ?? EMPTY_MQTT_REPORTS;
    const [formError, setFormError] = useState('');
    const [sampleTopic, setSampleTopic] = useState('');
    const [sampleCode, setSampleCode] = useState('');
    const [sampleTimezone, setSampleTimezone] = useState('+08:00');
    const [samplePayload, setSamplePayload] = useState(
        '{"deviceId":"D001","timestamp":1790740800123,"data":{"temperature":25.6,"humidity":60,"online":true}}'
    );
    const [preview, setPreview] = useState<{
        records: (MqttPreviewResult['records'][number] & { key: string })[];
    }>();
    const [previewError, setPreviewError] = useState('');
    const [previewBusy, setPreviewBusy] = useState(false);
    const previewSequence = useRef(0);
    const editor = useRef<HTMLDivElement>(null);

    const invalidatePreview = useCallback(() => {
        ++previewSequence.current;
        setPreview(undefined);
        setPreviewError('');
        setPreviewBusy(false);
    }, []);

    useEffect(() => {
        if (formError) editor.current?.parentElement?.scrollTo({ top: 0 });
    }, [formError]);

    useLayoutEffect(() => {
        if (open && !prevOpen.current && seed) {
            invalidatePreview();
            setFormError('');
            setTab(seed.initialTab);
            setExpandedPoints(seed.pointId ? [seed.pointId] : []);
            form.resetFields();
            form.setFieldsValue({
                ...seed.draft,
                ...getDeviceTypeBasicFormValues('MQTT', seed.editing),
            });
        }
        prevOpen.current = open;
    }, [open, seed, form, invalidatePreview]);

    const compile = () => {
        const compiled = compileMqttTemplate(form.getFieldsValue(true));
        form.setFieldValue('points', compiled.points);
        setFormError('');
        return compiled;
    };

    const validateMessages = () => {
        try {
            compile();
            message.success('属性引用与消息配置校验通过');
        } catch (error) {
            setFormError(error instanceof Error ? error.message : '模板无效');
        }
    };

    const submit = async () => {
        try {
            await form.validateFields();
        } catch {
            setFormError('请检查配置名称和点位属性。');
            return;
        }
        let compiled: MqttConfig;
        try {
            compiled = compile();
        } catch (error) {
            setFormError(error instanceof Error ? error.message : '模板无效');
            return;
        }
        const values = form.getFieldsValue(true);
        try {
            await onSave({
                id: seed?.editing?.id,
                name: values.name,
                enabled: values.enabled,
                remark: values.remark,
                config: compiled,
            });
        } catch {
            // 保存错误由统一 mutation 提示，保留当前编辑内容。
        }
    };

    const parseSample = async () => {
        const sequence = ++previewSequence.current;
        setPreviewBusy(true);
        setPreview(undefined);
        setPreviewError('');
        try {
            const result = await payloadPreview.mutateAsync({
                config: compile(),
                topic: sampleTopic,
                payload: samplePayload,
                deviceCode: sampleCode,
                timezone: sampleTimezone,
            });
            if (sequence === previewSequence.current)
                setPreview({
                    records: result.records.map((record) => ({ ...record, key: createUuid() })),
                });
        } catch (error) {
            if (sequence === previewSequence.current)
                setPreviewError(error instanceof Error ? error.message : '解析失败');
        } finally {
            if (sequence === previewSequence.current) setPreviewBusy(false);
        }
    };

    return (
        <FormModal
            open={open}
            width={880}
            title={seed?.editing ? '编辑 MQTT 设备类型' : '新增 MQTT 设备类型'}
            onCancel={onCancel}
            afterClose={() => {
                invalidatePreview();
                setFormError('');
                setExpandedPoints([]);
                form.resetFields();
                afterClose();
            }}
            onOk={submit}
            confirmLoading={saving}
            afterOpenChange={(visible) => {
                if (visible) editor.current?.parentElement?.scrollTo({ top: 0 });
            }}
        >
            <div ref={editor}>
                <Form
                    form={form}
                    layout="vertical"
                    onValuesChange={() => {
                        invalidatePreview();
                        setFormError('');
                    }}
                >
                    {formError && (
                        <Alert type="error" showIcon title={formError} className="mb-3" />
                    )}
                    <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.MQTT} />
                    <Tabs
                        activeKey={tab}
                        onChange={(key) => {
                            setTab(key);
                            editor.current?.parentElement?.scrollTo({ top: 0 });
                        }}
                        items={[
                            {
                                key: 'points',
                                label: (
                                    <span className="inline-flex items-center gap-1">
                                        设备属性（{points.length}）
                                        <HelpTip title="先定义属性，再在上报或控制消息中引用。属性可以仅用于控制；修改模板不会删除属性。" />
                                    </span>
                                ),
                                forceRender: true,
                                children: (
                                    <>
                                        <Table<MqttPoint>
                                            rowKey="id"
                                            size="small"
                                            pagination={false}
                                            dataSource={points}
                                            scroll={{ x: 650 }}
                                            columns={[
                                                {
                                                    title: '属性名称',
                                                    width: 160,
                                                    render: (_, _point, index) => (
                                                        <Form.Item
                                                            name={['points', index, 'name']}
                                                            className="mb-0"
                                                            rules={[
                                                                {
                                                                    required: true,
                                                                    whitespace: true,
                                                                    max: 100,
                                                                    message: '请输入属性名称',
                                                                },
                                                            ]}
                                                        >
                                                            <Input
                                                                aria-label={`属性 ${index + 1} 名称`}
                                                                maxLength={100}
                                                            />
                                                        </Form.Item>
                                                    ),
                                                },
                                                {
                                                    title: '分组',
                                                    width: 140,
                                                    render: (_, point, index) => (
                                                        <Form.Item
                                                            name={['points', index, 'group']}
                                                            className="mb-0"
                                                        >
                                                            <AutoComplete
                                                                aria-label={`${point.name}分组`}
                                                                allowClear
                                                                options={groupOptions.options}
                                                                placeholder="未分组"
                                                                filterOption={false}
                                                                onOpenChange={
                                                                    groupOptions.onOpenChange
                                                                }
                                                                onSearch={groupOptions.onSearch}
                                                            />
                                                        </Form.Item>
                                                    ),
                                                },
                                                {
                                                    title: '类型',
                                                    width: 120,
                                                    render: (_, point, index) => (
                                                        <Form.Item
                                                            name={['points', index, 'dataType']}
                                                            className="mb-0"
                                                        >
                                                            <Select
                                                                aria-label={`${point.name}类型`}
                                                                options={MQTT_POINT_TYPES}
                                                            />
                                                        </Form.Item>
                                                    ),
                                                },
                                                {
                                                    title: '单位',
                                                    width: 100,
                                                    render: (_, point, index) => (
                                                        <Form.Item
                                                            name={['points', index, 'unit']}
                                                            className="mb-0"
                                                        >
                                                            <Input
                                                                aria-label={`${point.name}单位`}
                                                                maxLength={32}
                                                            />
                                                        </Form.Item>
                                                    ),
                                                },
                                                {
                                                    title: '操作',
                                                    width: 130,
                                                    fixed: 'right',
                                                    render: (_, point) => (
                                                        <Space size={4}>
                                                            <Tooltip title="显示：关闭后仅隐藏展示，仍继续采集、计算、存储和告警。">
                                                                <Form.Item
                                                                    name={[
                                                                        'pointVisibility',
                                                                        point.id,
                                                                    ]}
                                                                    valuePropName="checked"
                                                                    initialValue
                                                                    noStyle
                                                                >
                                                                    <Switch
                                                                        size="small"
                                                                        aria-label={`显示${point.name}`}
                                                                    />
                                                                </Form.Item>
                                                            </Tooltip>
                                                            <Popconfirm
                                                                title="删除此属性？相关消息引用需要同步修改。"
                                                                onConfirm={() => {
                                                                    form.setFieldValue(
                                                                        'points',
                                                                        form
                                                                            .getFieldValue('points')
                                                                            .filter(
                                                                                (
                                                                                    current: MqttPoint
                                                                                ) =>
                                                                                    current.id !==
                                                                                    point.id
                                                                            )
                                                                    );
                                                                    invalidatePreview();
                                                                }}
                                                            >
                                                                <Button
                                                                    size="small"
                                                                    type="text"
                                                                    danger
                                                                >
                                                                    删除
                                                                </Button>
                                                            </Popconfirm>
                                                        </Space>
                                                    ),
                                                },
                                            ]}
                                            expandable={{
                                                expandedRowKeys: expandedPoints,
                                                onExpandedRowsChange: (keys) =>
                                                    setExpandedPoints(keys.map(String)),
                                                expandedRowRender: (point, index) => (
                                                    <>
                                                        <div className="mb-3 break-all text-xs text-slate-500">
                                                            属性 ID：{point.id}
                                                        </div>
                                                        <Form.List
                                                            name={['points', index, 'enumValues']}
                                                        >
                                                            {(
                                                                fields,
                                                                { add, remove: removeValue }
                                                            ) => (
                                                                <>
                                                                    {fields.map((field) => (
                                                                        <div
                                                                            key={field.key}
                                                                            className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] gap-x-2"
                                                                        >
                                                                            <Form.Item
                                                                                name={[
                                                                                    field.name,
                                                                                    'input',
                                                                                ]}
                                                                                label="枚举原值"
                                                                            >
                                                                                <Input
                                                                                    maxLength={256}
                                                                                />
                                                                            </Form.Item>
                                                                            <Form.Item
                                                                                name={[
                                                                                    field.name,
                                                                                    'output',
                                                                                ]}
                                                                                label="转换值"
                                                                            >
                                                                                <Input
                                                                                    maxLength={256}
                                                                                />
                                                                            </Form.Item>
                                                                            <Button
                                                                                className="mt-7"
                                                                                onClick={() =>
                                                                                    removeValue(
                                                                                        field.name
                                                                                    )
                                                                                }
                                                                            >
                                                                                删除
                                                                            </Button>
                                                                        </div>
                                                                    ))}
                                                                    <Button
                                                                        size="small"
                                                                        disabled={
                                                                            fields.length >= 64
                                                                        }
                                                                        onClick={() =>
                                                                            add({
                                                                                input: '',
                                                                                output: '',
                                                                            })
                                                                        }
                                                                    >
                                                                        添加枚举映射
                                                                    </Button>
                                                                </>
                                                            )}
                                                        </Form.List>
                                                    </>
                                                ),
                                            }}
                                        />
                                        <Button
                                            className="mt-3"
                                            disabled={points.length >= 256}
                                            onClick={() => {
                                                form.setFieldValue('points', [
                                                    ...form.getFieldValue('points'),
                                                    {
                                                        id: crypto.randomUUID(),
                                                        name: '',
                                                        field: '',
                                                        dataType: 'DOUBLE',
                                                    },
                                                ]);
                                                invalidatePreview();
                                            }}
                                        >
                                            添加属性
                                        </Button>
                                        <Divider titlePlacement="start">
                                            <span className="inline-flex items-center gap-1.5">
                                                固有属性
                                                <HelpTip title='在这里定义固有属性名称和类型，具体值在设备管理中逐项填写。控制消息用 "$param:固有属性名" 引用。' />
                                            </span>
                                        </Divider>
                                        <Form.Item
                                            name="identityProperty"
                                            label="设备标识符"
                                            rules={[
                                                {
                                                    required: true,
                                                    message: '请选择设备标识固有属性',
                                                },
                                            ]}
                                            tooltip="自行定义一个文本固有属性，再选择它作为设备标识符；具体值在设备管理中填写。"
                                        >
                                            <Select
                                                placeholder="选择用户定义的固有属性"
                                                options={properties
                                                    .filter(
                                                        (property) =>
                                                            property.dataType === 'STRING' &&
                                                            property.name.trim()
                                                    )
                                                    .map((property) => ({
                                                        value: property.name,
                                                        label: property.name,
                                                    }))}
                                            />
                                        </Form.Item>
                                        <Form.List name="parameters">
                                            {(fields, { add, remove }) => (
                                                <>
                                                    <Table
                                                        rowKey="key"
                                                        size="small"
                                                        pagination={false}
                                                        dataSource={fields}
                                                        scroll={{ x: 480 }}
                                                        columns={[
                                                            {
                                                                title: '固有属性名称',
                                                                render: (_, field) => (
                                                                    <Form.Item
                                                                        name={[field.name, 'name']}
                                                                        className="mb-0"
                                                                        rules={[
                                                                            {
                                                                                required: true,
                                                                                whitespace: true,
                                                                                message:
                                                                                    '请输入固有属性名称',
                                                                            },
                                                                        ]}
                                                                    >
                                                                        <Input
                                                                            aria-label={`固有属性 ${field.name + 1} 名称`}
                                                                            maxLength={100}
                                                                            placeholder="例如 stationAddress"
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                title: '类型',
                                                                width: 130,
                                                                render: (_, field) => (
                                                                    <Form.Item
                                                                        name={[
                                                                            field.name,
                                                                            'dataType',
                                                                        ]}
                                                                        className="mb-0"
                                                                        rules={[{ required: true }]}
                                                                    >
                                                                        <Select
                                                                            aria-label={`固有属性 ${field.name + 1} 类型`}
                                                                            options={[
                                                                                ...MQTT_POINT_TYPES,
                                                                                {
                                                                                    value: 'JSON',
                                                                                    label: 'JSON',
                                                                                },
                                                                            ]}
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                title: '操作',
                                                                width: 80,
                                                                render: (_, field) => (
                                                                    <Button
                                                                        type="link"
                                                                        danger
                                                                        onClick={() =>
                                                                            remove(field.name)
                                                                        }
                                                                    >
                                                                        删除
                                                                    </Button>
                                                                ),
                                                            },
                                                        ]}
                                                    />
                                                    <Button
                                                        className="mt-3"
                                                        disabled={fields.length >= 256}
                                                        onClick={() =>
                                                            add({
                                                                name: '',
                                                                dataType: 'STRING',
                                                            })
                                                        }
                                                    >
                                                        添加固有属性
                                                    </Button>
                                                </>
                                            )}
                                        </Form.List>
                                    </>
                                ),
                            },
                            {
                                key: 'report',
                                label: '上报消息',
                                forceRender: true,
                                children: (
                                    <>
                                        <Form.List name="reports">
                                            {(fields, { add, remove, move }) => (
                                                <>
                                                    <FormListCards
                                                        fields={fields}
                                                        minItemWidth={640}
                                                        move={(from, to) => {
                                                            move(from, to);
                                                            invalidatePreview();
                                                        }}
                                                        disabled={!canEdit || saving}
                                                        details={[
                                                            {
                                                                label: '消息名称',
                                                                required: true,
                                                                render: (field) => (
                                                                    <>
                                                                        <Form.Item
                                                                            name={[
                                                                                field.name,
                                                                                'id',
                                                                            ]}
                                                                            hidden
                                                                        >
                                                                            <Input />
                                                                        </Form.Item>
                                                                        <Form.Item
                                                                            name={[
                                                                                field.name,
                                                                                'name',
                                                                            ]}
                                                                            rules={[
                                                                                {
                                                                                    required: true,
                                                                                    whitespace: true,
                                                                                    max: 100,
                                                                                    message:
                                                                                        '请输入消息名称',
                                                                                },
                                                                            ]}
                                                                            className="!mb-0"
                                                                        >
                                                                            <Input
                                                                                aria-label={`上报消息 ${field.name + 1} 名称`}
                                                                                maxLength={100}
                                                                            />
                                                                        </Form.Item>
                                                                    </>
                                                                ),
                                                            },
                                                            {
                                                                label: '上报 Topic',
                                                                tooltip:
                                                                    'Topic 用 {param:固有属性名} 引用设备值；共享 Topic 时，在模板中引用所选设备标识固有属性。',
                                                                render: (field) => (
                                                                    <Form.Item
                                                                        name={[field.name, 'topic']}
                                                                        className="!mb-0"
                                                                    >
                                                                        <MqttMessageInput
                                                                            label={`上报消息 ${field.name + 1} Topic`}
                                                                            points={points}
                                                                            properties={properties}
                                                                            topic
                                                                            report
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                label: '订阅 QoS',
                                                                render: (field) => (
                                                                    <Form.Item
                                                                        name={[field.name, 'qos']}
                                                                        className="!mb-0"
                                                                    >
                                                                        <Select
                                                                            options={[0, 1, 2].map(
                                                                                (value) => ({
                                                                                    value,
                                                                                    label: `QoS ${value}`,
                                                                                })
                                                                            )}
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                label: '数据时间',
                                                                tooltip:
                                                                    '选择 $time 时，上报模板必须包含且只能包含一个完整的 "$time"。',
                                                                render: (field) => (
                                                                    <Form.Item
                                                                        name={[
                                                                            field.name,
                                                                            'timeSource',
                                                                        ]}
                                                                        rules={[
                                                                            {
                                                                                required: true,
                                                                                message:
                                                                                    '请选择数据时间',
                                                                            },
                                                                        ]}
                                                                        className="!mb-0"
                                                                    >
                                                                        <Select
                                                                            options={[
                                                                                {
                                                                                    value: 'payload',
                                                                                    label: '$time',
                                                                                },
                                                                                {
                                                                                    value: 'received',
                                                                                    label: '以上报时间为准',
                                                                                },
                                                                            ]}
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                label: '设备时间格式',
                                                                render: (field) => (
                                                                    <Form.Item
                                                                        name={[
                                                                            field.name,
                                                                            'timeFormat',
                                                                        ]}
                                                                        className="!mb-0"
                                                                    >
                                                                        <Select
                                                                            disabled={
                                                                                reports[field.name]
                                                                                    ?.timeSource !==
                                                                                'payload'
                                                                            }
                                                                            options={[
                                                                                {
                                                                                    value: 'unix_ms',
                                                                                    label: 'Unix 毫秒',
                                                                                },
                                                                                {
                                                                                    value: 'unix_s',
                                                                                    label: 'Unix 秒',
                                                                                },
                                                                                {
                                                                                    value: 'iso8601',
                                                                                    label: 'ISO 8601',
                                                                                },
                                                                            ]}
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                label: '上报消息模板',
                                                                tooltip:
                                                                    '用 $point:属性名 绑定消息属性，$param:固有属性名 标记设备标识。所有 JSON 字段均由你定义。',
                                                                render: (field) => (
                                                                    <Form.Item
                                                                        name={[
                                                                            field.name,
                                                                            'reportTemplate',
                                                                        ]}
                                                                        className="!mb-0"
                                                                    >
                                                                        <MqttMessageInput
                                                                            label={`上报消息 ${field.name + 1} 模板`}
                                                                            points={points}
                                                                            properties={properties}
                                                                            report
                                                                        />
                                                                    </Form.Item>
                                                                ),
                                                            },
                                                            {
                                                                label: '操作',
                                                                action: true,
                                                                render: (field) => (
                                                                    <Popconfirm
                                                                        title="删除此上报消息？"
                                                                        disabled={
                                                                            fields.length === 1
                                                                        }
                                                                        onConfirm={() => {
                                                                            remove(field.name);
                                                                            invalidatePreview();
                                                                        }}
                                                                    >
                                                                        <Button
                                                                            size="small"
                                                                            type="text"
                                                                            danger
                                                                            disabled={
                                                                                fields.length === 1
                                                                            }
                                                                        >
                                                                            删除消息
                                                                        </Button>
                                                                    </Popconfirm>
                                                                ),
                                                            },
                                                        ]}
                                                    />
                                                    <Space wrap className="mt-3">
                                                        <Button
                                                            disabled={fields.length >= 32}
                                                            onClick={() =>
                                                                add({
                                                                    id: crypto.randomUUID(),
                                                                    name: `上报消息 ${fields.length + 1}`,
                                                                    topic: '',
                                                                    reportTemplate: '{}',
                                                                    qos: 1,
                                                                    timeFormat: 'unix_ms',
                                                                    timeSource: 'received',
                                                                })
                                                            }
                                                        >
                                                            添加上报消息
                                                        </Button>
                                                        <Button onClick={validateMessages}>
                                                            校验消息配置
                                                        </Button>
                                                    </Space>
                                                </>
                                            )}
                                        </Form.List>
                                        <Collapse
                                            className="mt-4"
                                            items={[
                                                {
                                                    key: 'preview',
                                                    label: '上报解析测试',
                                                    children: (
                                                        <>
                                                            <Alert
                                                                type="info"
                                                                title="使用服务端解析器验证上报消息，不保存配置、不连接 Broker，也不下发控制消息。"
                                                                className="mb-3"
                                                            />
                                                            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                                                <Form.Item label="示例 Topic">
                                                                    <Input
                                                                        aria-label="示例 Topic"
                                                                        value={sampleTopic}
                                                                        onChange={(event) => {
                                                                            invalidatePreview();
                                                                            setSampleTopic(
                                                                                event.target.value
                                                                            );
                                                                        }}
                                                                    />
                                                                </Form.Item>
                                                                <Form.Item
                                                                    label="测试设备标识符"
                                                                    tooltip="共享 Topic 时可留空，查看所有设备记录。"
                                                                >
                                                                    <Input
                                                                        aria-label="测试设备标识符"
                                                                        value={sampleCode}
                                                                        onChange={(event) => {
                                                                            invalidatePreview();
                                                                            setSampleCode(
                                                                                event.target.value
                                                                            );
                                                                        }}
                                                                    />
                                                                </Form.Item>
                                                            </div>
                                                            <Form.Item label="实际 JSON 消息">
                                                                <JsonEditor
                                                                    label="实际 JSON 消息"
                                                                    value={samplePayload}
                                                                    onChange={(value) => {
                                                                        invalidatePreview();
                                                                        setSamplePayload(value);
                                                                    }}
                                                                />
                                                            </Form.Item>
                                                            <Form.Item
                                                                label="测试设备时区"
                                                                tooltip="仅用于不含时区的 ISO 时间，格式为 ±HH:MM。"
                                                            >
                                                                <Input
                                                                    value={sampleTimezone}
                                                                    maxLength={6}
                                                                    onChange={(event) => {
                                                                        invalidatePreview();
                                                                        setSampleTimezone(
                                                                            event.target.value
                                                                        );
                                                                    }}
                                                                />
                                                            </Form.Item>
                                                            <Button
                                                                onClick={parseSample}
                                                                loading={previewBusy}
                                                            >
                                                                解析消息
                                                            </Button>
                                                            {previewError && (
                                                                <Alert
                                                                    className="mt-3"
                                                                    type="error"
                                                                    title={previewError}
                                                                />
                                                            )}
                                                            {preview?.records.map((record) => (
                                                                <section
                                                                    key={record.key}
                                                                    className="mt-3"
                                                                >
                                                                    <h4>{`设备 ${record.deviceCode || '未识别'} · ${record.time}`}</h4>
                                                                    {record.errors.length > 0 && (
                                                                        <Alert
                                                                            type="warning"
                                                                            className="mb-2"
                                                                            title={record.errors.join(
                                                                                '；'
                                                                            )}
                                                                        />
                                                                    )}
                                                                    <Table
                                                                        rowKey="id"
                                                                        size="small"
                                                                        pagination={false}
                                                                        tableLayout="auto"
                                                                        scroll={{
                                                                            x: 'max-content',
                                                                        }}
                                                                        dataSource={record.points}
                                                                        columns={[
                                                                            {
                                                                                title: '点位',
                                                                                dataIndex: 'name',
                                                                            },
                                                                            {
                                                                                title: '值',
                                                                                dataIndex: 'value',
                                                                            },
                                                                            {
                                                                                title: '单位',
                                                                                dataIndex: 'unit',
                                                                            },
                                                                        ]}
                                                                    />
                                                                </section>
                                                            ))}
                                                            {preview &&
                                                                preview.records.length === 0 && (
                                                                    <Empty description="未找到设备记录" />
                                                                )}
                                                        </>
                                                    ),
                                                },
                                            ]}
                                        />
                                    </>
                                ),
                            },
                            {
                                key: 'commands',
                                label: (
                                    <span className="inline-flex items-center gap-1">
                                        控制消息（{commands.length}）
                                        <HelpTip title="可配置多种控制消息，下发时选择一种。每条消息独立选择必填控制点，选填属性未填写时省略对应的 JSON 字段。" />
                                    </span>
                                ),
                                forceRender: true,
                                children: (
                                    <Form.List name="commands">
                                        {(fields, { add, remove: removeCommand, move }) => (
                                            <>
                                                <FormListCards
                                                    fields={fields}
                                                    minItemWidth={640}
                                                    move={move}
                                                    disabled={!canEdit || saving}
                                                    details={[
                                                        {
                                                            label: '消息名称',
                                                            required: true,
                                                            render: (field) => (
                                                                <Form.Item
                                                                    name={[field.name, 'name']}
                                                                    rules={[
                                                                        {
                                                                            required: true,
                                                                            whitespace: true,
                                                                            max: 100,
                                                                            message:
                                                                                '请输入消息名称',
                                                                        },
                                                                    ]}
                                                                    className="!mb-0"
                                                                >
                                                                    <Input
                                                                        aria-label={`控制消息 ${field.name + 1} 名称`}
                                                                        maxLength={100}
                                                                        placeholder="例如：设置目标温度"
                                                                    />
                                                                </Form.Item>
                                                            ),
                                                        },
                                                        {
                                                            label: '控制 Topic',
                                                            tooltip:
                                                                '可插入 {param:固有属性名} 或 {point:属性名}，每个占位符独占一层。',
                                                            render: (field) => (
                                                                <Form.Item
                                                                    name={[field.name, 'topic']}
                                                                    className="!mb-0"
                                                                >
                                                                    <MqttMessageInput
                                                                        label={`控制消息 ${field.name + 1} Topic`}
                                                                        points={points}
                                                                        properties={properties}
                                                                        topic
                                                                    />
                                                                </Form.Item>
                                                            ),
                                                        },
                                                        {
                                                            label: '控制消息模板',
                                                            tooltip:
                                                                '使用 "$point:属性名" 引用本次填写的控制值，"$param:固有属性名" 引用设备固有属性。字段名称、结构和指令关联值均由你定义。',
                                                            render: (field) => (
                                                                <Form.Item
                                                                    name={[field.name, 'template']}
                                                                    className="!mb-0"
                                                                >
                                                                    <MqttMessageInput
                                                                        label={`控制消息 ${field.name + 1} 模板`}
                                                                        points={points}
                                                                        properties={properties}
                                                                    />
                                                                </Form.Item>
                                                            ),
                                                        },
                                                        {
                                                            label: '设备回执规则（JSON，可选）',
                                                            tooltip:
                                                                'matchFields 与原指令同路径字段比较，须包含用户定义的必填控制属性；关联值应在每次操作中唯一。超时不会自动重发。留空时仅确认 Broker 接收。',
                                                            render: (field) => (
                                                                <Form.Item
                                                                    name={[field.name, 'response']}
                                                                    getValueProps={(
                                                                        value: unknown
                                                                    ) => ({
                                                                        value:
                                                                            typeof value ===
                                                                            'string'
                                                                                ? value
                                                                                : value
                                                                                  ? JSON.stringify(
                                                                                        value,
                                                                                        null,
                                                                                        2
                                                                                    )
                                                                                  : '',
                                                                    })}
                                                                    className="!mb-0"
                                                                >
                                                                    <JsonEditor
                                                                        label={`${commands[field.name]?.name || `控制消息 ${field.name + 1}`}回执规则 JSON`}
                                                                        placeholder={
                                                                            '{"topic":"用户定义的设备回执 Topic","matchFields":["/用户定义的关联字段"],"codeField":"/用户定义的结果字段","successCode":0,"timeoutMs":10000}'
                                                                        }
                                                                    />
                                                                </Form.Item>
                                                            ),
                                                        },
                                                        {
                                                            label: '必填控制点',
                                                            tooltip:
                                                                '仅列出当前 Topic 或消息引用的属性。Topic 和数组直接引用的属性必须设为必填。',
                                                            render: (field) => {
                                                                const command =
                                                                    commands[field.name];
                                                                let referenced: MqttPoint[] = [];
                                                                try {
                                                                    referenced = mqttCommandPoints(
                                                                        command?.template || '{}',
                                                                        points,
                                                                        command?.topic || ''
                                                                    );
                                                                } catch {
                                                                    /* 编辑中的模板由保存校验报告错误。 */
                                                                }
                                                                return (
                                                                    <Form.Item
                                                                        name={[
                                                                            field.name,
                                                                            'requiredPointIds',
                                                                        ]}
                                                                        className="!mb-0"
                                                                    >
                                                                        <Checkbox.Group
                                                                            options={referenced.map(
                                                                                (point) => ({
                                                                                    label: point.name,
                                                                                    value: point.id,
                                                                                })
                                                                            )}
                                                                        />
                                                                    </Form.Item>
                                                                );
                                                            },
                                                        },
                                                        {
                                                            label: '操作',
                                                            action: true,
                                                            render: (field) => (
                                                                <Popconfirm
                                                                    title="删除此控制消息？"
                                                                    onConfirm={() =>
                                                                        removeCommand(field.name)
                                                                    }
                                                                >
                                                                    <Button
                                                                        size="small"
                                                                        type="text"
                                                                        danger
                                                                    >
                                                                        删除消息
                                                                    </Button>
                                                                </Popconfirm>
                                                            ),
                                                        },
                                                    ]}
                                                />
                                                <Button
                                                    disabled={fields.length >= 32}
                                                    onClick={() => {
                                                        add({
                                                            id: crypto.randomUUID(),
                                                            name: '',
                                                            topic: '',
                                                            template: '{}',
                                                            requiredPointIds: [],
                                                        });
                                                    }}
                                                >
                                                    添加控制消息
                                                </Button>
                                                <Button className="ml-2" onClick={validateMessages}>
                                                    校验消息配置
                                                </Button>
                                            </>
                                        )}
                                    </Form.List>
                                ),
                            },
                        ]}
                    />
                </Form>
            </div>
        </FormModal>
    );
}
