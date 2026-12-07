import { PlusOutlined, QuestionCircleOutlined, ReloadOutlined } from '@ant-design/icons';
import { Alert, App, Button, Grid, Input, Result, Space, Tabs, Tag, Typography } from 'antd';
import type { TablePaginationConfig } from 'antd/es/table';
import { useMemo, useState } from 'react';
import { PageContainer } from '@/components/page_container';
import { usePermissions } from '@/hooks/use_permission';
import {
    useKeyCreate,
    useKeyDelete,
    useKeyRotate,
    useKeyUpdate,
    useMqttCreate,
    useMqttDelete,
    useMqttUpdate,
    useOpenDevices,
    useOpenKeys,
    useOpenLogs,
    useOpenMqtt,
    useOpenWebhooks,
    useWebhookCreate,
    useWebhookDelete,
    useWebhookUpdate,
} from './open_access.service';
import type { Access } from './open_access.types';
import { AccessKeysSection } from './components/access_keys_tab';
import { AccessLogsTab } from './components/access_logs_tab';
import {
    AccessKeyFormModal,
    AccessLogDetailDrawer,
    AccessUsageModal,
    MqttFormModal,
    TAB_LOG,
    TAB_MQTT,
    TAB_WEBHOOK,
    WebhookFormModal,
} from './components/access_modals';
import { AccessMqttTab } from './components/access_mqtt_tab';
import { AccessWebhooksTab } from './components/access_webhooks_tab';

const { Search } = Input;
const EMPTY_KEYS: Access.KeyItem[] = [];
const EMPTY_WEBHOOKS: Access.WebhookItem[] = [];
const EMPTY_DEVICES: Access.DeviceOption[] = [];
const EMPTY_MQTT: Access.MqttItem[] = [];

function AccessContent() {
    const screens = Grid.useBreakpoint();
    const { modal } = App.useApp();
    const { has } = usePermissions();
    const [activeTab, setActiveTab] = useState(TAB_WEBHOOK);
    const [webhookKeyword, setWebhookKeyword] = useState('');
    const [mqttKeyword, setMqttKeyword] = useState('');
    const [mqttModalOpen, setMqttModalOpen] = useState(false);
    const [editingMqtt, setEditingMqtt] = useState<Access.MqttItem | null>(null);
    const [logKeyword, setLogKeyword] = useState('');
    const [logQuery, setLogQuery] = useState<Access.LogQuery>({ page: 1, pageSize: 20 });
    const [accessKeyModalOpen, setAccessKeyModalOpen] = useState(false);
    const [webhookModalOpen, setWebhookModalOpen] = useState(false);
    const [usageModalOpen, setUsageModalOpen] = useState(false);
    const [editingAccessKey, setEditingAccessKey] = useState<Access.KeyItem | null>(null);
    const [editingWebhook, setEditingWebhook] = useState<Access.WebhookItem | null>(null);
    const [selectedLog, setSelectedLog] = useState<Access.LogItem | null>(null);
    const [logDetailOpen, setLogDetailOpen] = useState(false);
    const {
        data: accessKeys = EMPTY_KEYS,
        isLoading: loadingAccessKeys,
        isFetching: refreshingKeys,
        refetch: refreshKeys,
    } = useOpenKeys();
    const {
        data: webhooks = EMPTY_WEBHOOKS,
        isLoading: loadingWebhooks,
        isFetching: refreshingWebhooks,
        refetch: refreshWebhooks,
    } = useOpenWebhooks(undefined, { enabled: activeTab === TAB_WEBHOOK || webhookModalOpen });
    const { data: devices = EMPTY_DEVICES, isLoading: loadingDevices } = useOpenDevices({
        enabled: accessKeys.length > 0 || accessKeyModalOpen || activeTab === TAB_LOG,
    });
    const {
        data: logPage,
        isLoading: loadingLogs,
        isFetching: refreshingLogs,
        refetch: refreshLogs,
    } = useOpenLogs(logQuery, { enabled: activeTab === TAB_LOG });
    const keyCreate = useKeyCreate();
    const keyUpdate = useKeyUpdate();
    const keyRotate = useKeyRotate();
    const keyDelete = useKeyDelete();
    const webhookCreate = useWebhookCreate();
    const webhookUpdate = useWebhookUpdate();
    const webhookDelete = useWebhookDelete();
    const {
        data: mqtt = EMPTY_MQTT,
        isLoading: loadingMqtt,
        isFetching: refreshingMqtt,
        refetch: refreshMqtt,
    } = useOpenMqtt({ enabled: activeTab === TAB_MQTT || mqttModalOpen });
    const mqttCreate = useMqttCreate();
    const mqttUpdate = useMqttUpdate();
    const mqttDelete = useMqttDelete();
    const canAdd = has('iot:open-access:add');
    const canEdit = has('iot:open-access:edit');
    const canDelete = has('iot:open-access:delete');
    const fixedActions = Boolean(screens.md);
    const accessLogs = logPage?.list ?? [];
    const logTotal = logPage?.total ?? 0;
    const deviceMap = useMemo(
        () => new Map(devices.map((device) => [device.id, device])),
        [devices]
    );
    const webhookEnabledCount = webhooks.filter((item) => item.status === 'enabled').length;
    const coveredDeviceCount = new Set(accessKeys.flatMap((item) => item.deviceIds)).size;
    const deviceSearchText = (deviceId: string) => {
        const device = deviceMap.get(deviceId);
        return device ? `${device.name} ${device.deviceCode} ${device.id}` : deviceId;
    };
    const filteredWebhooks = (() => {
        const keyword = webhookKeyword.trim().toLowerCase();
        if (!keyword) return webhooks;
        return webhooks.filter((item) =>
            [
                item.name,
                item.url,
                item.accessKeyName,
                item.lastError ?? '',
                item.deviceIds.map(deviceSearchText).join(' '),
            ]
                .join(' ')
                .toLowerCase()
                .includes(keyword)
        );
    })();
    const filteredMqtt = (() => {
        const keyword = mqttKeyword.trim().toLowerCase();
        if (!keyword) return mqtt;
        return mqtt.filter((row) =>
            [row.name, row.brokerUrl, row.accessKeyName].some((value) =>
                value.toLowerCase().includes(keyword)
            )
        );
    })();
    const filteredLogs = (() => {
        const keyword = logKeyword.trim().toLowerCase();
        if (!keyword) return accessLogs;
        return accessLogs.filter((item) =>
            [
                item.accessKeyName ?? '',
                item.webhookName ?? '',
                item.action,
                item.eventType ?? '',
                item.target ?? '',
                item.deviceCode ?? '',
                item.message ?? '',
                item.deviceId ? deviceSearchText(item.deviceId) : '',
            ]
                .join(' ')
                .toLowerCase()
                .includes(keyword)
        );
    })();
    const showSecret = (secret: Access.KeySecret, title: string) => {
        modal.info({
            title,
            width: 640,
            okText: '我已保存',
            content: (
                <div className="space-y-3">
                    <Alert
                        type="warning"
                        showIcon
                        title="该认证 Key 只会展示这一次"
                        description="请立即复制保存；后续页面只保留前缀，无法再次查看完整明文。"
                    />
                    <div className="rounded-lg bg-slate-50 p-3">
                        <div className="mb-2 text-sm text-slate-500">完整认证 Key</div>
                        <Typography.Paragraph
                            copyable={{ text: secret.accessKey }}
                            className="!mb-0 break-all font-mono text-sm"
                        >
                            {secret.accessKey}
                        </Typography.Paragraph>
                    </div>
                </div>
            ),
        });
    };
    const updateLogQuery = (patch: Partial<Access.LogQuery>) => {
        setLogQuery((previous) => ({ ...previous, ...patch, page: 1 }));
    };
    const handleLogTableChange = (pagination: TablePaginationConfig) => {
        setLogQuery((previous) => ({
            ...previous,
            page: pagination.current ?? Number(previous.page ?? 1),
            pageSize: pagination.pageSize ?? Number(previous.pageSize ?? 20),
        }));
    };

    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                        <h3 className="m-0 text-base font-medium">开放接入</h3>
                        {activeTab === TAB_WEBHOOK && (
                            <Tag color="processing">设备范围继承调用配置，不单独配置</Tag>
                        )}
                    </div>
                    <Space wrap>
                        <Search
                            allowClear
                            value={
                                activeTab === TAB_WEBHOOK
                                    ? webhookKeyword
                                    : activeTab === TAB_MQTT
                                      ? mqttKeyword
                                      : logKeyword
                            }
                            placeholder={
                                activeTab === TAB_WEBHOOK
                                    ? '搜索名称 / 回调地址 / 调用配置 / 设备 / 错误信息'
                                    : activeTab === TAB_MQTT
                                      ? '搜索名称 / Broker / Topic / 调用配置'
                                      : '搜索调用配置 / 设备 / 目标 / 事件 / 摘要'
                            }
                            onChange={(event) => {
                                if (activeTab === TAB_WEBHOOK) {
                                    setWebhookKeyword(event.target.value);
                                } else if (activeTab === TAB_MQTT) {
                                    setMqttKeyword(event.target.value);
                                } else {
                                    setLogKeyword(event.target.value);
                                }
                            }}
                            className="w-full sm:w-[320px]"
                        />
                        <Button
                            icon={<ReloadOutlined />}
                            loading={
                                refreshingKeys ||
                                refreshingWebhooks ||
                                refreshingMqtt ||
                                refreshingLogs
                            }
                            onClick={() => {
                                void refreshKeys();
                                if (activeTab === TAB_WEBHOOK) void refreshWebhooks();
                                else if (activeTab === TAB_MQTT) void refreshMqtt();
                                else void refreshLogs();
                            }}
                        >
                            刷新
                        </Button>
                        <Button
                            icon={<QuestionCircleOutlined />}
                            onClick={() => setUsageModalOpen(true)}
                        >
                            使用说明
                        </Button>
                        {canAdd && (
                            <Button
                                type="primary"
                                icon={<PlusOutlined />}
                                onClick={() => {
                                    setEditingAccessKey(null);
                                    setAccessKeyModalOpen(true);
                                }}
                            >
                                新建调用配置
                            </Button>
                        )}
                        {activeTab === TAB_MQTT && canAdd && (
                            <Button
                                icon={<PlusOutlined />}
                                disabled={!accessKeys.length}
                                onClick={() => {
                                    setEditingMqtt(null);
                                    setMqttModalOpen(true);
                                }}
                            >
                                新建 MQTT 推送
                            </Button>
                        )}
                        {activeTab === TAB_WEBHOOK && canAdd && (
                            <Button
                                icon={<PlusOutlined />}
                                disabled={!accessKeys.length}
                                onClick={() => {
                                    setEditingWebhook(null);
                                    setWebhookModalOpen(true);
                                }}
                            >
                                新建 Webhook
                            </Button>
                        )}
                    </Space>
                </div>
            }
        >
            <div className="min-h-0 flex-1 overflow-y-auto pr-1">
                <AccessKeysSection
                    accessKeys={accessKeys}
                    webhooksTotal={webhooks.length}
                    webhooksCount={webhookEnabledCount}
                    logTotal={logTotal}
                    coveredDeviceCount={coveredDeviceCount}
                    loading={loadingAccessKeys}
                    canAdd={canAdd}
                    canEdit={canEdit}
                    canDelete={canDelete}
                    fixedActions={fixedActions}
                    deviceMap={deviceMap}
                    onEdit={(record) => {
                        setEditingAccessKey(record);
                        setAccessKeyModalOpen(true);
                    }}
                    onRotate={(id) =>
                        keyRotate
                            .mutateAsync(id)
                            .then((secret) => showSecret(secret, '认证 Key 已轮换'))
                    }
                    onDelete={(id) => keyDelete.mutateAsync(id)}
                />

                <div className="rounded-xl border border-slate-200 bg-white">
                    <Tabs
                        activeKey={activeTab}
                        onChange={setActiveTab}
                        className="px-4 pt-3 pb-4"
                        items={[
                            {
                                key: TAB_WEBHOOK,
                                label: `Webhook (${webhooks.length})`,
                                children: (
                                    <AccessWebhooksTab
                                        webhooks={filteredWebhooks}
                                        loading={loadingWebhooks}
                                        canEdit={canEdit}
                                        canDelete={canDelete}
                                        fixedActions={fixedActions}
                                        deviceMap={deviceMap}
                                        onEdit={(record) => {
                                            setEditingWebhook(record);
                                            setWebhookModalOpen(true);
                                        }}
                                        onDelete={(id) => webhookDelete.mutateAsync(id)}
                                    />
                                ),
                            },
                            {
                                key: TAB_MQTT,
                                label: `MQTT (${mqtt.length})`,
                                children: (
                                    <AccessMqttTab
                                        items={filteredMqtt}
                                        loading={loadingMqtt}
                                        canEdit={canEdit}
                                        canDelete={canDelete}
                                        fixedActions={fixedActions}
                                        onEdit={(row) => {
                                            setEditingMqtt(row);
                                            setMqttModalOpen(true);
                                        }}
                                        onDelete={(id) => mqttDelete.mutateAsync(id)}
                                    />
                                ),
                            },
                            {
                                key: TAB_LOG,
                                label: `调用记录 (${logTotal})`,
                                children: (
                                    <AccessLogsTab
                                        logs={filteredLogs}
                                        accessKeys={accessKeys}
                                        logPage={logPage}
                                        logQuery={logQuery}
                                        loading={loadingLogs}
                                        fixedActions={fixedActions}
                                        deviceMap={deviceMap}
                                        onUpdateQuery={updateLogQuery}
                                        onTableChange={handleLogTableChange}
                                        onReset={() => {
                                            setLogKeyword('');
                                            setLogQuery({
                                                page: 1,
                                                pageSize: Number(logQuery.pageSize ?? 20),
                                            });
                                        }}
                                        onSelectLog={(item) => {
                                            setSelectedLog(item);
                                            setLogDetailOpen(true);
                                        }}
                                    />
                                ),
                            },
                        ]}
                    />
                </div>
            </div>

            <AccessKeyFormModal
                open={accessKeyModalOpen}
                editing={editingAccessKey}
                loading={keyCreate.isPending || keyUpdate.isPending}
                devices={devices}
                devicesLoading={loadingDevices}
                onCancel={() => setAccessKeyModalOpen(false)}
                afterClose={() => setEditingAccessKey(null)}
                onFinish={(values) => {
                    if (editingAccessKey) {
                        keyUpdate.mutate(
                            { id: editingAccessKey.id, data: values },
                            { onSuccess: () => setAccessKeyModalOpen(false) }
                        );
                        return;
                    }
                    keyCreate.mutate(values, {
                        onSuccess: (secret) => {
                            setAccessKeyModalOpen(false);
                            showSecret(secret, '认证 Key 已创建');
                        },
                    });
                }}
            />

            <MqttFormModal
                open={mqttModalOpen}
                editing={editingMqtt}
                accessKeys={accessKeys}
                loading={mqttCreate.isPending || mqttUpdate.isPending}
                onCancel={() => setMqttModalOpen(false)}
                afterClose={() => setEditingMqtt(null)}
                onFinish={(data) => {
                    const options = { onSuccess: () => setMqttModalOpen(false) };
                    if (editingMqtt) mqttUpdate.mutate({ id: editingMqtt.id, data }, options);
                    else mqttCreate.mutate(data, options);
                }}
            />

            <WebhookFormModal
                open={webhookModalOpen}
                editing={editingWebhook}
                loading={webhookCreate.isPending || webhookUpdate.isPending}
                accessKeys={accessKeys}
                onCancel={() => setWebhookModalOpen(false)}
                afterClose={() => setEditingWebhook(null)}
                onFinish={(values) => {
                    if (editingWebhook) {
                        webhookUpdate.mutate(
                            { id: editingWebhook.id, data: values },
                            { onSuccess: () => setWebhookModalOpen(false) }
                        );
                        return;
                    }
                    webhookCreate.mutate(values, {
                        onSuccess: () => setWebhookModalOpen(false),
                    });
                }}
            />

            <AccessUsageModal open={usageModalOpen} onCancel={() => setUsageModalOpen(false)} />
            <AccessLogDetailDrawer
                open={logDetailOpen}
                selectedLog={selectedLog}
                deviceMap={deviceMap}
                onClose={() => setLogDetailOpen(false)}
                afterClose={() => setSelectedLog(null)}
            />
        </PageContainer>
    );
}

export function AccessPage() {
    const { has } = usePermissions();
    if (!has('iot:open-access:query')) {
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有开放接入查询权限，请联系管理员分配 iot:open-access:query"
                />
            </PageContainer>
        );
    }
    return <AccessContent />;
}

export default AccessPage;
