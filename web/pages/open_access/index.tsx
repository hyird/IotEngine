import { Button } from '@heroui/react/button';
import { CircleHelp, Plus, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { PageContainer } from '@/components/page_container';
import { Result } from '@/components/ui/feedback';
import { SearchInput } from '@/components/ui/input';
import { StatusChip } from '@/components/ui/status';
import { PageTabs } from '@/components/ui/tabs';
import { useBreakpoint } from '@/hooks/use_breakpoint';
import { usePermissions } from '@/hooks/use_permission';
import { AccessKeyFormModal } from './keys/access_key_form_modal';
import { AccessKeysSection } from './keys/access_keys_section';
import { useAccessKeys } from './keys/use_access_keys';
import { AccessLogsTab } from './logs/access_logs_tab';
import { useAccessLogs } from './logs/use_access_logs';
import { AccessMqttTab } from './mqtt/access_mqtt_tab';
import { MqttFormModal } from './mqtt/mqtt_form_modal';
import { useMqtt } from './mqtt/use_mqtt';
import { AccessSummary } from './overview/access_summary';
import { AccessUsageModal } from './usage/access_usage_modal';
import { AccessWebhooksTab } from './webhook/access_webhooks_tab';
import { useWebhooks } from './webhook/use_webhooks';
import { WebhookFormModal } from './webhook/webhook_form_modal';

const TAB_WEBHOOK = 'webhook';
const TAB_LOG = 'access-log';
const TAB_MQTT = 'mqtt';

function AccessContent() {
    const { has } = usePermissions();
    const [activeTab, setActiveTab] = useState(TAB_WEBHOOK);
    const [usageModalOpen, setUsageModalOpen] = useState(false);
    const canAdd = has('iot:open-access:add');
    const canEdit = has('iot:open-access:edit');
    const canDelete = has('iot:open-access:delete');
    const fixedActions = useBreakpoint('md');
    const keys = useAccessKeys(activeTab === TAB_LOG);
    const { accessKeys, deviceMap } = keys;
    const webhooks = useWebhooks(activeTab === TAB_WEBHOOK, accessKeys);
    const mqtt = useMqtt(activeTab === TAB_MQTT, accessKeys);
    const logs = useAccessLogs(activeTab === TAB_LOG);
    const logTotal = logs.query.data?.total ?? 0;
    const active = activeTab === TAB_WEBHOOK ? webhooks : activeTab === TAB_MQTT ? mqtt : logs;
    const placeholder =
        activeTab === TAB_WEBHOOK
            ? '搜索名称 / 回调地址 / 调用配置 / 设备 / 错误信息'
            : activeTab === TAB_MQTT
              ? '搜索名称 / Broker / Topic / 调用配置'
              : '搜索调用配置 / 设备 / 目标 / 事件 / 摘要';
    const actions = { canEdit, canDelete, fixedActions };

    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                        <h3 className="m-0 text-base font-medium">开放接入</h3>
                        {activeTab === TAB_WEBHOOK && (
                            <StatusChip color="processing">
                                设备范围继承调用配置，不单独配置
                            </StatusChip>
                        )}
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <SearchInput
                            allowClear
                            value={active.keyword}
                            placeholder={placeholder}
                            onChange={(event) => active.setKeyword(event.target.value)}
                            className="w-full sm:w-[320px]"
                        />
                        <Button
                            variant="outline"
                            isPending={
                                keys.query.isFetching ||
                                webhooks.query.isFetching ||
                                mqtt.query.isFetching ||
                                logs.query.isFetching
                            }
                            onPress={() => {
                                void keys.query.refetch();
                                void active.query.refetch();
                            }}
                        >
                            <RefreshCw size="1em" />
                            刷新
                        </Button>
                        <Button variant="outline" onPress={() => setUsageModalOpen(true)}>
                            <CircleHelp size="1em" />
                            使用说明
                        </Button>
                        {canAdd && (
                            <Button onPress={() => keys.editor.show(null)}>
                                <Plus size="1em" />
                                新建调用配置
                            </Button>
                        )}
                        {activeTab === TAB_MQTT && canAdd && (
                            <Button
                                variant="outline"
                                isDisabled={!accessKeys.length}
                                onPress={() => mqtt.editor.show(null)}
                            >
                                <Plus size="1em" />
                                新建 MQTT 推送
                            </Button>
                        )}
                        {activeTab === TAB_WEBHOOK && canAdd && (
                            <Button
                                variant="outline"
                                isDisabled={!accessKeys.length}
                                onPress={() => webhooks.editor.show(null)}
                            >
                                <Plus size="1em" />
                                新建 Webhook
                            </Button>
                        )}
                    </div>
                </div>
            }
        >
            <div className="min-h-0 flex-1 overflow-y-auto pr-1">
                <AccessSummary
                    accessKeys={accessKeys}
                    webhooks={webhooks.items}
                    logTotal={logTotal}
                />
                <AccessKeysSection
                    accessKeys={accessKeys}
                    loading={keys.query.isLoading}
                    canAdd={canAdd}
                    {...actions}
                    deviceMap={deviceMap}
                    onEdit={keys.editor.show}
                    onRotate={keys.onRotate}
                    onDelete={keys.onDelete}
                />
                <div className="rounded-xl border border-separator bg-surface">
                    <PageTabs
                        activeKey={activeTab}
                        onChange={setActiveTab}
                        className="px-4 pt-3 pb-4"
                        items={[
                            {
                                key: TAB_WEBHOOK,
                                label: `Webhook (${webhooks.items.length})`,
                                children: (
                                    <AccessWebhooksTab
                                        webhooks={webhooks.items}
                                        keyword={webhooks.keyword}
                                        loading={webhooks.query.isLoading}
                                        {...actions}
                                        deviceMap={deviceMap}
                                        onEdit={webhooks.editor.show}
                                        onDelete={webhooks.onDelete}
                                    />
                                ),
                            },
                            {
                                key: TAB_MQTT,
                                label: `MQTT (${mqtt.items.length})`,
                                children: (
                                    <AccessMqttTab
                                        items={mqtt.items}
                                        keyword={mqtt.keyword}
                                        loading={mqtt.query.isLoading}
                                        {...actions}
                                        onEdit={mqtt.editor.show}
                                        onDelete={mqtt.onDelete}
                                    />
                                ),
                            },
                            {
                                key: TAB_LOG,
                                label: `调用记录 (${logTotal})`,
                                children: (
                                    <AccessLogsTab
                                        state={logs}
                                        accessKeys={accessKeys}
                                        fixedActions={fixedActions}
                                        deviceMap={deviceMap}
                                    />
                                ),
                            },
                        ]}
                    />
                </div>
            </div>
            <AccessKeyFormModal
                editor={keys.editor}
                devices={keys.devices}
                devicesLoading={keys.devicesLoading}
            />
            <MqttFormModal editor={mqtt.editor} accessKeys={accessKeys} />
            <WebhookFormModal editor={webhooks.editor} accessKeys={accessKeys} />
            <AccessUsageModal open={usageModalOpen} onCancel={() => setUsageModalOpen(false)} />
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
