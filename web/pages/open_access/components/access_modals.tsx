import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import {
    Alert,
    Button,
    DatePicker,
    Descriptions,
    Drawer,
    Form,
    Input,
    InputNumber,
    Popover,
    Select,
    Space,
    Switch,
    Tabs,
    Tag,
    Typography,
} from 'antd';
import type { Dayjs } from 'dayjs';
import dayjs from 'dayjs';
import { useEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { formatDateTime } from '@/utils/date_time';
import { validateForm } from '@/utils/validation';
import { keySaveSchema, mqttSaveSchema, webhookSaveSchema } from '../open_access.schema';
import type { Access } from '../open_access.types';

const { TextArea } = Input;

export const TAB_WEBHOOK = 'webhook';
export const TAB_LOG = 'access-log';
export const TAB_MQTT = 'mqtt';
export const SCOPE_OPTIONS: Array<{
    label: string;
    shortLabel: string;
    value: Access.Scope;
    color: string;
}> = [
    { label: '读取实时数据', shortLabel: '实时', value: 'device:realtime', color: 'blue' },
    { label: '读取历史数据', shortLabel: '历史', value: 'device:history', color: 'gold' },
    { label: '下发设备命令', shortLabel: '控制', value: 'device:command', color: 'purple' },
    { label: '读取告警', shortLabel: '告警', value: 'alert:read', color: 'red' },
];
export const EVENT_TYPE_OPTIONS: Array<{
    label: string;
    value: Access.EventType;
    color: string;
}> = [
    { label: '数据上报', value: 'device.data.reported', color: 'blue' },
    { label: '图片上报', value: 'device.image.reported', color: 'cyan' },
    { label: '命令已接受', value: 'device.command.accepted', color: 'orange' },
    { label: '命令状态更新', value: 'device.command.updated', color: 'geekblue' },
    { label: '告警触发', value: 'device.alert.triggered', color: 'red' },
    { label: '告警恢复', value: 'device.alert.resolved', color: 'green' },
];
export const STATUS_OPTIONS: Array<{
    label: string;
    value: Access.Status;
}> = [
    { label: '启用', value: 'enabled' },
    { label: '禁用', value: 'disabled' },
];
export const LOG_DIRECTION_OPTIONS = [
    { label: '主动调用', value: 'pull' },
    { label: '事件推送', value: 'push' },
];
export const LOG_STATUS_OPTIONS = [
    { label: '成功', value: 'success' },
    { label: '失败', value: 'failed' },
];
export const LOG_ACTION_OPTIONS = [
    { label: '设备列表', value: 'device-list' },
    { label: '实时查询', value: 'realtime' },
    { label: '历史查询', value: 'history' },
    { label: '控制下发', value: 'command' },
    { label: '告警查询', value: 'alert' },
    { label: 'Webhook 推送', value: 'webhook' },
    { label: 'MQTT 推送', value: 'mqtt' },
];
export const EXAMPLE_DEVICE_ID = '018f8ad8-7b9a-7ef1-bd92-6a90127d5d44';
export const AUTH_HEADER_EXAMPLE = 'X-Access-Key: <你的AccessKey>';
export const DEVICE_LIST_EXAMPLE = [
    'curl -X GET "https://your-host/open-api/device/list?page=1&pageSize=50" \\',
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 返回授权范围内设备的 id / code / name',
].join('\n');
export const REALTIME_EXAMPLE = [
    `curl -X GET "https://your-host/open-api/device/realtime?deviceId=${EXAMPLE_DEVICE_ID}" \\`,
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 返回 device + points，未采集点位的 value 为 null',
].join('\n');
export const HISTORY_EXAMPLE = [
    `curl -X GET "https://your-host/open-api/device/history?deviceId=${EXAMPLE_DEVICE_ID}&startTime=2026-07-22T00:00:00Z&endTime=2026-07-22T23:59:59Z&page=1&pageSize=20" \\`,
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# startTime / endTime 必填，时间统一使用带时区的 ISO 8601',
].join('\n');
export const COMMAND_EXAMPLE = [
    `curl -X POST "https://your-host/open-api/device/command" \\`,
    '  -H "Content-Type: application/json" \\',
    '  -H "X-Access-Key: <你的AccessKey>" \\',
    `  -d '{"deviceId":"${EXAMPLE_DEVICE_ID}","idempotency_key":"019f0000-0000-7000-8000-000000000005","elements":[{"elementId":"019f0000-0000-7000-8000-000000000004","value":"1"}]}'`,
    '',
    '# 接口受理成功不等于设备已经执行，最终结果以命令响应为准',
].join('\n');
export const ALERT_EXAMPLE = [
    'curl -X GET "https://your-host/open-api/device/alert?status=active&severity=critical&page=1&pageSize=20" \\',
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 可追加 deviceId，仅能查询当前 AccessKey 授权范围',
].join('\n');
export const WEBHOOK_HEADER_EXAMPLE = [
    'X-IOT-Event: device.data.reported',
    'X-IOT-Timestamp: 2026-07-22T08:00:00Z',
    'X-IOT-Delivery: 019f891e-4d2f-77c3-9d23-222dbd8383ee',
    'X-IOT-Signature: sha256=<lowercase-hmac-hex>',
    '',
    '# X-IOT-Signature 仅在配置签名密钥时发送',
].join('\n');
export const WEBHOOK_PAYLOAD_EXAMPLE = JSON.stringify(
    {
        event: 'device.data.reported',
        time: '2026-07-22T08:00:00Z',
        deliveryId: '019f891e-4d2f-77c3-9d23-222dbd8383ee',
        data: {
            device: { id: EXAMPLE_DEVICE_ID, code: 'ST001', name: '泵站一号' },
            points: [
                {
                    id: '019f0000-0000-7000-8000-000000000003',
                    access: 'ro',
                    name: '水位',
                    value: 12.34,
                    unit: 'm',
                    time: '2026-07-22T07:59:58Z',
                },
                {
                    id: '019f0000-0000-7000-8000-000000000004',
                    name: '水泵开关',
                    access: 'rw',
                    value: 0,
                    unit: '',
                    time: '2026-07-22T07:59:58Z',
                },
            ],
        },
    },
    null,
    2
);
interface AccessKeyFormValues {
    name: string;
    status: Access.Status;
    allowRealtime: boolean;
    allowHistory: boolean;
    allowCommand: boolean;
    allowAlert: boolean;
    deviceIds: string[];
    expiresAt?: Dayjs | null;
    remark?: string;
}
interface WebhookHeaderFormItem {
    key: string;
    value: string;
}
interface WebhookFormValues {
    accessKeyId: string;
    name: string;
    url: string;
    status: Access.Status;
    timeoutSeconds: number;
    skipTlsVerify: boolean;
    eventTypes: Access.EventType[];
    secret?: string;
    headers?: WebhookHeaderFormItem[];
}
export function eventMeta(eventType?: string | null) {
    return EVENT_TYPE_OPTIONS.find((item) => item.value === eventType);
}
export function actionLabel(action: string) {
    return LOG_ACTION_OPTIONS.find((item) => item.value === action)?.label ?? action;
}
export function formatPayload(payload?: Record<string, unknown>) {
    if (!payload || Object.keys(payload).length === 0) return '';
    return JSON.stringify(payload, null, 2);
}
export function renderEventTypes(eventTypes: Access.EventType[]) {
    return (
        <Space size={[4, 4]} wrap>
            {eventTypes.map((eventType) => {
                const meta = eventMeta(eventType);
                return (
                    <Tag key={eventType} color={meta?.color ?? 'default'}>
                        {meta?.label ?? eventType}
                    </Tag>
                );
            })}
        </Space>
    );
}
function UsageCodeBlock({
    title,
    description,
    code,
}: {
    title: string;
    description: string;
    code: string;
}) {
    return (
        <div className="rounded-xl border border-slate-200 bg-slate-50 p-4">
            <div className="mb-2 text-sm font-medium text-slate-800">{title}</div>
            <div className="mb-3 text-xs leading-5 text-slate-500">{description}</div>
            <Typography.Paragraph
                copyable={{ text: code, tooltips: ['复制示例', '已复制'] }}
                className="!mb-0 whitespace-pre-wrap rounded-lg bg-slate-950 p-3 font-mono text-xs !text-slate-100"
            >
                {code}
            </Typography.Paragraph>
        </div>
    );
}
function JsonPayloadCard({
    title,
    content,
    emptyText = '暂无内容',
}: {
    title: string;
    content?: string;
    emptyText?: string;
}) {
    return (
        <div className="rounded-xl border border-slate-200 bg-slate-50 p-4">
            <div className="mb-3 text-sm font-medium text-slate-800">{title}</div>
            {content ? (
                <Typography.Paragraph
                    copyable={{ text: content, tooltips: ['复制内容', '已复制'] }}
                    className="!mb-0 max-h-[360px] overflow-auto whitespace-pre-wrap rounded-lg bg-slate-950 p-3 font-mono text-xs !text-slate-100"
                >
                    {content}
                </Typography.Paragraph>
            ) : (
                <div className="rounded-lg bg-white px-3 py-6 text-center text-sm text-slate-400">
                    {emptyText}
                </div>
            )}
        </div>
    );
}
export function AccessKeyFormModal({
    open,
    editing,
    loading,
    devices,
    devicesLoading,
    onCancel,
    afterClose,
    onFinish,
}: {
    open: boolean;
    editing: Access.KeyItem | null;
    loading: boolean;
    devices: Access.DeviceOption[];
    devicesLoading: boolean;
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: Access.KeySaveDto) => void;
}) {
    const [form] = Form.useForm<AccessKeyFormValues>();
    const prevOpenRef = useRef(false);
    const selectedDeviceIds = Form.useWatch('deviceIds', form) ?? [];
    const allowCommand = Form.useWatch('allowCommand', form) ?? false;
    const selectableDeviceIds = useMemo(
        () =>
            devices
                .filter((device) => !allowCommand || device.canCommand)
                .map((device) => device.id),
        [allowCommand, devices]
    );
    const allDevicesSelected =
        selectableDeviceIds.length > 0 &&
        selectableDeviceIds.every((id) => selectedDeviceIds.includes(id));
    useEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        if (editing) {
            form.setFieldsValue({
                name: editing.name,
                status: editing.status,
                allowRealtime: editing.scopes.includes('device:realtime'),
                allowHistory: editing.scopes.includes('device:history'),
                allowCommand: editing.scopes.includes('device:command'),
                allowAlert: editing.scopes.includes('alert:read'),
                deviceIds: editing.deviceIds,
                expiresAt: editing.expiresAt ? dayjs(editing.expiresAt) : null,
                remark: editing.remark ?? undefined,
            });
            return;
        }
        form.setFieldsValue({
            status: 'enabled',
            allowRealtime: true,
            allowHistory: true,
            allowCommand: false,
            allowAlert: false,
            deviceIds: [],
            expiresAt: null,
        });
    }, [editing, form, open]);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑主动调用配置' : '新建主动调用配置'}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={loading}
            destroyOnHidden
        >
            <Form<AccessKeyFormValues>
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    const scopes: Access.Scope[] = [];
                    if (values.allowRealtime) scopes.push('device:realtime');
                    if (values.allowHistory) scopes.push('device:history');
                    if (values.allowCommand) scopes.push('device:command');
                    if (values.allowAlert) scopes.push('alert:read');
                    const payload = {
                        name: values.name,
                        status: values.status,
                        scopes,
                        deviceIds: values.deviceIds,
                        expiresAt: values.expiresAt?.toISOString() ?? null,
                        remark: values.remark?.trim() || null,
                    };
                    const validated = validateForm(form, keySaveSchema, payload);
                    if (validated) onFinish(validated);
                }}
            >
                <Form.Item label="配置名称" name="name" required>
                    <Input maxLength={64} placeholder="例如：第三方数据平台" />
                </Form.Item>

                <Form.Item
                    label="可访问设备"
                    name="deviceIds"
                    required
                    extra={
                        <div className="mt-1 flex flex-wrap items-center justify-between gap-2">
                            <span>该设备范围同时用于主动调用、Webhook 和 MQTT 推送</span>
                            <Space size={8}>
                                <Button
                                    type="link"
                                    size="small"
                                    className="!h-auto !p-0"
                                    disabled={!selectableDeviceIds.length || allDevicesSelected}
                                    onClick={() =>
                                        form.setFieldsValue({ deviceIds: selectableDeviceIds })
                                    }
                                >
                                    选择全部
                                </Button>
                                <Button
                                    type="link"
                                    size="small"
                                    className="!h-auto !p-0"
                                    disabled={!selectedDeviceIds.length}
                                    onClick={() => form.setFieldsValue({ deviceIds: [] })}
                                >
                                    清空
                                </Button>
                            </Space>
                        </div>
                    }
                >
                    <Select
                        mode="multiple"
                        maxTagCount="responsive"
                        allowClear
                        showSearch
                        loading={devicesLoading}
                        placeholder="选择允许访问的设备"
                        optionFilterProp="label"
                        options={devices.map((device) => ({
                            label: `${device.name} (${device.deviceCode || device.id})`,
                            value: device.id,
                            disabled: allowCommand && !device.canCommand,
                        }))}
                    />
                </Form.Item>

                <div className="grid grid-cols-2 gap-x-4 sm:grid-cols-4">
                    <Form.Item label="实时查询" name="allowRealtime" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Form.Item>
                    <Form.Item label="历史查询" name="allowHistory" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Form.Item>
                    <Form.Item label="控制下发" name="allowCommand" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Form.Item>
                    <Form.Item label="告警查询" name="allowAlert" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Form.Item>
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Form.Item>
                    <Form.Item label="过期时间" name="expiresAt">
                        <DatePicker
                            showTime
                            format="YYYY-MM-DD HH:mm:ss"
                            allowClear
                            className="!w-full"
                            placeholder="为空表示不过期"
                        />
                    </Form.Item>
                </div>

                <Form.Item label="备注" name="remark">
                    <TextArea
                        rows={3}
                        maxLength={200}
                        placeholder="记录用途、对接方、联系人等信息"
                    />
                </Form.Item>
            </Form>
        </FormModal>
    );
}
export function WebhookFormModal({
    open,
    editing,
    loading,
    accessKeys,
    onCancel,
    afterClose,
    onFinish,
}: {
    open: boolean;
    editing: Access.WebhookItem | null;
    loading: boolean;
    accessKeys: Access.KeyItem[];
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: Access.WebhookSaveDto) => void;
}) {
    const [form] = Form.useForm<WebhookFormValues>();
    const prevOpenRef = useRef(false);
    const selectedAccessKeyId = Form.useWatch('accessKeyId', form);
    const selectedAccessKey = accessKeys.find((item) => item.id === selectedAccessKeyId);
    useEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        if (editing) {
            form.setFieldsValue({
                accessKeyId: editing.accessKeyId,
                name: editing.name,
                url: editing.url,
                status: editing.status,
                eventTypes: editing.eventTypes,
                timeoutSeconds: editing.timeoutSeconds,
                skipTlsVerify: editing.skipTlsVerify,
                secret: '',
                headers: Object.entries(editing.headers).map(([key, value]) => ({ key, value })),
            });
            return;
        }
        form.setFieldsValue({
            accessKeyId: accessKeys.length === 1 ? accessKeys[0]?.id : undefined,
            status: 'enabled',
            timeoutSeconds: 5,
            skipTlsVerify: false,
            eventTypes: ['device.data.reported'],
            headers: [],
        });
    }, [accessKeys, editing, form, open]);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑 Webhook' : '新建 Webhook'}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={loading}
            destroyOnHidden
        >
            <Form<WebhookFormValues>
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    const headers = Object.fromEntries(
                        (values.headers ?? [])
                            .map((item) => ({ key: item.key.trim(), value: item.value.trim() }))
                            .filter((item) => item.key.length > 0)
                            .map((item) => [item.key, item.value])
                    );
                    const secret = values.secret?.trim();
                    const payload: Access.WebhookSaveDto = {
                        accessKeyId: values.accessKeyId,
                        name: values.name,
                        url: values.url,
                        status: values.status,
                        timeoutSeconds: values.timeoutSeconds,
                        skipTlsVerify: values.skipTlsVerify,
                        headers,
                        eventTypes: values.eventTypes,
                        secret: secret || undefined,
                    };
                    const validated = validateForm(form, webhookSaveSchema, payload);
                    if (validated) onFinish(validated);
                }}
            >
                <Alert
                    type="info"
                    showIcon
                    className="mb-4"
                    title="设备范围说明"
                    description="Webhook 不单独配置设备，推送范围完全继承所绑定调用配置的设备列表。"
                />

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item
                        label="绑定调用配置"
                        name="accessKeyId"
                        required
                        extra={
                            selectedAccessKey
                                ? `当前继承 ${selectedAccessKey.deviceIds.length} 台设备`
                                : '请选择一个已配置设备范围的调用配置'
                        }
                    >
                        <Select
                            showSearch
                            placeholder="选择调用配置"
                            optionFilterProp="label"
                            options={accessKeys.map((item) => ({
                                label: `${item.name} (${item.accessKeyPrefix})`,
                                value: item.id,
                                disabled: item.deviceIds.length === 0,
                            }))}
                        />
                    </Form.Item>
                    <Form.Item label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Form.Item>
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="名称" name="name" required>
                        <Input maxLength={64} placeholder="例如：运营平台回调" />
                    </Form.Item>
                    <Form.Item label="超时时间" name="timeoutSeconds" required>
                        <InputNumber
                            min={1}
                            max={30}
                            suffix="秒"
                            className="!w-full"
                            placeholder="1-30"
                        />
                    </Form.Item>
                </div>

                <Form.Item label="回调地址" name="url" required>
                    <Input placeholder="https://example.com/webhook" />
                </Form.Item>
                <Form.Item
                    label="跳过 TLS 证书验证"
                    name="skipTlsVerify"
                    valuePropName="checked"
                    tooltip="仅用于自签名证书等受控环境；开启后无法验证目标服务器身份。"
                >
                    <Switch checkedChildren="已跳过" unCheckedChildren="严格验证" />
                </Form.Item>
                <Form.Item label="订阅事件" name="eventTypes" required>
                    <Select
                        mode="multiple"
                        maxTagCount="responsive"
                        options={EVENT_TYPE_OPTIONS.map((item) => ({
                            label: item.label,
                            value: item.value,
                        }))}
                        placeholder="选择需要推送的事件"
                    />
                </Form.Item>
                <Form.Item
                    label="签名密钥"
                    name="secret"
                    tooltip={editing ? '留空表示保持原密钥不变' : '可选，用于生成 X-IOT-Signature'}
                >
                    <Input.Password maxLength={255} placeholder="不填则不启用签名密钥" />
                </Form.Item>

                <Form.List name="headers">
                    {(fields, { add, remove }) => (
                        <div className="rounded-lg border border-dashed border-slate-300 p-4">
                            <div className="mb-3 flex items-center justify-between gap-2">
                                <div className="flex items-center gap-1.5">
                                    <div className="font-medium text-slate-800">自定义 Header</div>
                                    <HelpTip title="用于透传租户标识、来源系统等额外信息" />
                                </div>
                                <Button type="dashed" icon={<PlusOutlined />} onClick={() => add()}>
                                    添加 Header
                                </Button>
                            </div>
                            {fields.length === 0 && (
                                <div className="rounded-md bg-slate-50 px-3 py-2 text-sm text-slate-500">
                                    当前没有额外 Header
                                </div>
                            )}
                            {fields.map((field) => (
                                <div
                                    key={field.key}
                                    className="mb-3 flex items-start gap-2 last:mb-0"
                                >
                                    <Form.Item
                                        className="mb-0 flex-1"
                                        name={[field.name, 'key']}
                                        rules={[{ required: true, message: '请输入 Header 名称' }]}
                                    >
                                        <Input placeholder="X-Tenant-Id" />
                                    </Form.Item>
                                    <Form.Item
                                        className="mb-0 flex-1"
                                        name={[field.name, 'value']}
                                        rules={[{ required: true, message: '请输入 Header 值' }]}
                                    >
                                        <Input placeholder="tenant-a" />
                                    </Form.Item>
                                    <Button
                                        danger
                                        type="text"
                                        icon={<DeleteOutlined />}
                                        onClick={() => remove(field.name)}
                                    />
                                </div>
                            ))}
                        </div>
                    )}
                </Form.List>
            </Form>
        </FormModal>
    );
}
export function MqttFormModal({
    open,
    editing,
    loading,
    accessKeys,
    onCancel,
    afterClose,
    onFinish,
}: {
    open: boolean;
    editing: Access.MqttItem | null;
    loading: boolean;
    accessKeys: Access.KeyItem[];
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: Access.MqttSaveDto) => void;
}) {
    const [form] = Form.useForm<Access.MqttSaveDto & { clearPassword?: boolean }>();
    const prevOpenRef = useRef(false);
    const keyId = Form.useWatch('accessKeyId', form);
    const selected = accessKeys.find((key) => key.id === keyId);
    const availableEvents = EVENT_TYPE_OPTIONS.filter((event) =>
        selected?.scopes.includes(
            event.value.startsWith('device.alert.')
                ? 'alert:read'
                : event.value.startsWith('device.command.')
                  ? 'device:command'
                  : 'device:realtime'
        )
    );
    useEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(
            editing
                ? { ...editing, password: '', clearPassword: false }
                : {
                      accessKeyId: accessKeys.length === 1 ? accessKeys[0]?.id : undefined,
                      status: 'enabled',
                      timeoutSeconds: 5,
                      eventTypes: [],
                  }
        );
    }, [accessKeys, editing, form, open]);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑 MQTT 推送' : '新建 MQTT 推送'}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={loading}
            destroyOnHidden
        >
            <Form
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    const { clearPassword, ...fields } = values;
                    const payload = {
                        ...fields,
                        username: fields.username || null,
                        password: clearPassword ? null : fields.password || undefined,
                    };
                    const validated = validateForm(form, mqttSaveSchema, payload);
                    if (validated) onFinish(validated);
                }}
            >
                <Alert
                    className="mb-4"
                    type="info"
                    showIcon
                    title="按授权范围推送"
                    description="继承调用配置的设备和权限。Topic 固定为 iot/{deviceId}，通过 JSON 的 event 字段区分事件。使用 MQTT 3.1.1 / QoS 1；接收方请按 deliveryId 去重。"
                />
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item
                        label="绑定调用配置"
                        name="accessKeyId"
                        required
                        extra={
                            selected
                                ? `当前继承 ${selected.deviceIds.length} 台设备`
                                : '先选择调用配置'
                        }
                    >
                        <Select
                            options={accessKeys.map((key) => ({ label: key.name, value: key.id }))}
                            onChange={() => form.setFieldValue('eventTypes', [])}
                        />
                    </Form.Item>
                    <Form.Item label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Form.Item>
                    <Form.Item label="名称" name="name" required>
                        <Input maxLength={64} />
                    </Form.Item>
                    <Form.Item label="投递超时" name="timeoutSeconds" required>
                        <InputNumber min={1} max={30} suffix="秒" className="w-full" />
                    </Form.Item>
                </div>
                <Form.Item
                    label="Broker 地址"
                    name="brokerUrl"
                    required
                    tooltip="mqtt://host:1883 或 mqtts://host:8883；TLS 会验证服务器证书和主机名。"
                >
                    <Input placeholder="mqtts://broker.example.com:8883" />
                </Form.Item>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="用户名" name="username">
                        <Input autoComplete="off" />
                    </Form.Item>
                    <Form.Item
                        label="密码"
                        name="password"
                        tooltip={editing?.hasPassword ? '已保存密码；留空保留原值' : '可选'}
                    >
                        <Input.Password autoComplete="new-password" />
                    </Form.Item>
                </div>
                {editing?.hasPassword && (
                    <Form.Item label="清除已保存密码" name="clearPassword" valuePropName="checked">
                        <Switch />
                    </Form.Item>
                )}
                <Form.Item label="推送事件" name="eventTypes" required>
                    <Select
                        mode="multiple"
                        maxTagCount="responsive"
                        options={availableEvents}
                        placeholder="选择调用配置授权的事件"
                    />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export function renderDeviceIdentity(
    deviceMap: ReadonlyMap<string, Access.DeviceOption>,
    deviceId: string,
    fallbackCode?: string | null
) {
    const device = deviceMap.get(deviceId);
    const name = device?.name || deviceId;
    const code = device?.deviceCode || fallbackCode;
    return (
        <span className="inline-flex min-w-0 flex-col leading-4">
            <span className="truncate">{name}</span>
            {code && <span className="font-mono text-[11px] text-slate-400">{code}</span>}
        </span>
    );
}

export function renderDeviceScope(
    deviceMap: ReadonlyMap<string, Access.DeviceOption>,
    deviceIds: string[]
) {
    if (deviceIds.length === 0) return '--';
    const visible = deviceIds.slice(0, 2);
    const hidden = deviceIds.slice(2);
    return (
        <div className="max-w-[300px]">
            <div className="mb-1 text-xs text-slate-500">{deviceIds.length} 台设备</div>
            <Space size={[4, 4]} wrap>
                {visible.map((deviceId) => (
                    <Tag key={deviceId} className="!py-1">
                        {renderDeviceIdentity(deviceMap, deviceId)}
                    </Tag>
                ))}
                {hidden.length > 0 && (
                    <Popover
                        trigger="hover"
                        title="设备明细"
                        content={
                            <div className="max-w-[360px]">
                                <Space size={[4, 4]} wrap>
                                    {deviceIds.map((deviceId) => (
                                        <Tag key={deviceId} className="!py-1">
                                            {renderDeviceIdentity(deviceMap, deviceId)}
                                        </Tag>
                                    ))}
                                </Space>
                            </div>
                        }
                    >
                        <Tag color="processing">+{hidden.length}</Tag>
                    </Popover>
                )}
            </Space>
        </div>
    );
}

export function renderScopes(scopes: Access.Scope[]) {
    return (
        <Space size={[4, 4]} wrap>
            {SCOPE_OPTIONS.filter((item) => scopes.includes(item.value)).map((item) => (
                <Tag key={item.value} color={item.color}>
                    {item.shortLabel}
                </Tag>
            ))}
        </Space>
    );
}

export function AccessUsageModal({ open, onCancel }: { open: boolean; onCancel: () => void }) {
    return (
        <FormModal
            open={open}
            title="开放接入使用说明"
            footer={null}
            width="min(980px, 95vw)"
            styles={{ container: { maxHeight: '86dvh' } }}
            destroyOnHidden
            onCancel={onCancel}
        >
            <Tabs
                size="small"
                items={[
                    {
                        key: 'usage-call',
                        label: '数据查询与控制',
                        children: (
                            <div className="space-y-4">
                                <Alert
                                    type="info"
                                    showIcon
                                    title="主动调用说明"
                                    description="一个调用配置可统一管理实时、历史、控制和告警权限。建议先获取授权设备 UUID，后续请求统一使用设备 ID。"
                                />
                                <div className="mx-auto max-w-4xl space-y-4">
                                    <UsageCodeBlock
                                        title="1. 鉴权方式"
                                        description="AccessKey 只通过请求头传递，避免密钥出现在 URL 和代理日志中。"
                                        code={AUTH_HEADER_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="2. 设备列表"
                                        description="先获取当前 AccessKey 可访问设备的 UUID、编码和名称。"
                                        code={DEVICE_LIST_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="3. 实时数据查询"
                                        description="按设备 UUID 查询当前点位数据。"
                                        code={REALTIME_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="4. 历史数据查询"
                                        description="指定 UTC 时间范围，并可使用分页参数。"
                                        code={HISTORY_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="5. 控制下发"
                                        description="传入 elementId 和字符串值；受理结果与设备实际执行结果是两个阶段。"
                                        code={COMMAND_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="6. 告警查询"
                                        description="可按设备、状态和严重级别筛选授权范围内的告警。"
                                        code={ALERT_EXAMPLE}
                                    />
                                </div>
                            </div>
                        ),
                    },
                    {
                        key: 'usage-mqtt',
                        label: 'MQTT 推送',
                        children: (
                            <div className="space-y-4">
                                <Alert
                                    type="info"
                                    showIcon
                                    title="接收 MQTT 事件"
                                    description="先创建调用配置，再在 MQTT 页签绑定该配置并填写 Broker 和需要的事件。Topic 固定为 iot/{deviceId}，订阅端使用自己的 Broker 账号。MQTT 推送体与 Webhook 相同，按 deliveryId 去重；所有时间为 UTC。"
                                />
                                <UsageCodeBlock
                                    title="订阅示例"
                                    description="Topic 固定为 iot/{deviceId}；按设备 UUID 或通配符订阅，通过 JSON 的 event 字段区分事件。"
                                    code={
                                        "mosquitto_sub -h broker.example.com -p 8883 --capath /etc/ssl/certs -u subscriber -t 'iot/+' -q 1"
                                    }
                                />
                                <UsageCodeBlock
                                    title="事件体示例"
                                    description="QoS 1 可能重复投递；Broker 确认表示已接收，不代表下游业务已处理。"
                                    code={WEBHOOK_PAYLOAD_EXAMPLE}
                                />
                            </div>
                        ),
                    },
                    {
                        key: 'usage-webhook',
                        label: 'Webhook 推送',
                        children: (
                            <div className="space-y-4">
                                <Alert
                                    type="info"
                                    showIcon
                                    title="推送说明"
                                    description={
                                        <>
                                            Webhook 按事件类型过滤，设备范围继承绑定调用配置。
                                            <br />
                                            事件包括：
                                            {renderEventTypes(
                                                EVENT_TYPE_OPTIONS.map((item) => item.value)
                                            )}
                                        </>
                                    }
                                />
                                <div className="mx-auto max-w-4xl space-y-4">
                                    <UsageCodeBlock
                                        title="1. 接收方需要关注的请求头"
                                        description="配置 secret 时，以原始请求体计算 HMAC-SHA256 签名。"
                                        code={WEBHOOK_HEADER_EXAMPLE}
                                    />
                                    <UsageCodeBlock
                                        title="2. Webhook 推送体示例"
                                        description="使用 deliveryId 去重，所有时间均为 UTC ISO 8601。"
                                        code={WEBHOOK_PAYLOAD_EXAMPLE}
                                    />
                                </div>
                            </div>
                        ),
                    },
                ]}
            />
        </FormModal>
    );
}

export function AccessLogDetailDrawer({
    open,
    selectedLog,
    deviceMap,
    onClose,
    afterClose,
}: {
    open: boolean;
    selectedLog: Access.LogItem | null;
    deviceMap: ReadonlyMap<string, Access.DeviceOption>;
    onClose: () => void;
    afterClose?: () => void;
}) {
    const selectedRequest = formatPayload(selectedLog?.requestPayload);
    const selectedResponse = formatPayload(selectedLog?.responsePayload);
    const selectedEvent = eventMeta(selectedLog?.eventType);
    return (
        <Drawer
            title="调用记录详情"
            open={open}
            size={880}
            styles={{ wrapper: { maxWidth: '100vw' } }}
            destroyOnHidden
            onClose={onClose}
            afterOpenChange={(visible) => {
                if (!visible) afterClose?.();
            }}
        >
            {selectedLog && (
                <div className="space-y-4">
                    <Descriptions
                        bordered
                        size="small"
                        column={{ xs: 1, sm: 2 }}
                        items={[
                            {
                                key: 'createdAt',
                                label: '时间',
                                children: formatDateTime(selectedLog.createdAt),
                            },
                            {
                                key: 'status',
                                label: '结果',
                                children: (
                                    <Space size={8} wrap>
                                        <Tag
                                            color={
                                                selectedLog.status === 'success'
                                                    ? 'success'
                                                    : 'error'
                                            }
                                        >
                                            {selectedLog.status === 'success' ? '成功' : '失败'}
                                        </Tag>
                                        <span>
                                            {selectedLog.action === 'mqtt'
                                                ? 'MQTT / QoS 1'
                                                : `HTTP ${selectedLog.httpStatus ?? '--'}`}
                                        </span>
                                    </Space>
                                ),
                            },
                            {
                                key: 'accessKey',
                                label: '调用配置',
                                children: selectedLog.accessKeyName ?? '--',
                            },
                            {
                                key: 'webhook',
                                label: '推送配置',
                                children: selectedLog.mqttName ?? selectedLog.webhookName ?? '--',
                            },
                            {
                                key: 'direction',
                                label: '来源',
                                children: (
                                    <Tag
                                        color={selectedLog.direction === 'pull' ? 'blue' : 'purple'}
                                    >
                                        {selectedLog.direction === 'pull' ? '主动调用' : '事件推送'}
                                    </Tag>
                                ),
                            },
                            {
                                key: 'action',
                                label: '动作',
                                children: actionLabel(selectedLog.action),
                            },
                            {
                                key: 'eventType',
                                label: '事件',
                                children: selectedLog.eventType ? (
                                    <Tag color={selectedEvent?.color ?? 'default'}>
                                        {selectedEvent?.label ?? selectedLog.eventType}
                                    </Tag>
                                ) : (
                                    '--'
                                ),
                            },
                            {
                                key: 'httpMethod',
                                label: '请求方法',
                                children: selectedLog.httpMethod?.toUpperCase() ?? '--',
                            },
                            {
                                key: 'target',
                                label: '目标',
                                span: 2,
                                children: selectedLog.target ?? '--',
                            },
                            {
                                key: 'device',
                                label: '设备',
                                children: selectedLog.deviceId
                                    ? renderDeviceIdentity(
                                          deviceMap,
                                          selectedLog.deviceId,
                                          selectedLog.deviceCode
                                      )
                                    : selectedLog.deviceCode || '--',
                            },
                            {
                                key: 'requestIp',
                                label: '请求 IP',
                                children: selectedLog.requestIp ?? '--',
                            },
                            {
                                key: 'message',
                                label: '摘要',
                                span: 2,
                                children: selectedLog.message ?? '--',
                            },
                        ]}
                    />
                    <div className="grid grid-cols-1 gap-4">
                        <JsonPayloadCard
                            title="请求体"
                            content={selectedRequest}
                            emptyText="当前记录没有请求体"
                        />
                        <JsonPayloadCard
                            title="响应体"
                            content={selectedResponse}
                            emptyText="当前记录没有响应体"
                        />
                    </div>
                </div>
            )}
        </Drawer>
    );
}
