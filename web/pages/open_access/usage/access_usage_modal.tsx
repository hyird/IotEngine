import { FormModal } from '@/components/form_modal';
import { CopyText } from '@/components/ui/copy_text';
import { Notice } from '@/components/ui/feedback';
import { PageTabs } from '@/components/ui/tabs';
import { EVENT_TYPE_OPTIONS, renderEventTypes } from '../delivery/events';

const EXAMPLE_DEVICE_ID = '018f8ad8-7b9a-7ef1-bd92-6a90127d5d44';
const AUTH_HEADER_EXAMPLE = 'X-Access-Key: <你的AccessKey>';
const DEVICE_LIST_EXAMPLE = [
    'curl -X GET "https://your-host/open-api/device/list?page=1&pageSize=50" \\',
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 返回授权范围内设备的 id / code / name',
].join('\n');
const REALTIME_EXAMPLE = [
    `curl -X GET "https://your-host/open-api/device/realtime?deviceId=${EXAMPLE_DEVICE_ID}" \\`,
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 返回 device + points，未采集点位的 value 为 null',
].join('\n');
const HISTORY_EXAMPLE = [
    `curl -X GET "https://your-host/open-api/device/history?deviceId=${EXAMPLE_DEVICE_ID}&startTime=2026-07-22T00:00:00Z&endTime=2026-07-22T23:59:59Z&page=1&pageSize=20" \\`,
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# startTime / endTime 必填，时间统一使用带时区的 ISO 8601',
].join('\n');
const COMMAND_EXAMPLE = [
    `curl -X POST "https://your-host/open-api/device/command" \\`,
    '  -H "Content-Type: application/json" \\',
    '  -H "X-Access-Key: <你的AccessKey>" \\',
    `  -d '{"deviceId":"${EXAMPLE_DEVICE_ID}","idempotency_key":"019f0000-0000-7000-8000-000000000005","elements":[{"elementId":"019f0000-0000-7000-8000-000000000004","value":"1"}]}'`,
    '',
    '# 接口受理成功不等于设备已经执行，最终结果以命令响应为准',
].join('\n');
const ALERT_EXAMPLE = [
    'curl -X GET "https://your-host/open-api/device/alert?status=active&severity=critical&page=1&pageSize=20" \\',
    '  -H "X-Access-Key: <你的AccessKey>"',
    '',
    '# 可追加 deviceId，仅能查询当前 AccessKey 授权范围',
].join('\n');
const WEBHOOK_HEADER_EXAMPLE = [
    'X-IOT-Event: device.data.reported',
    'X-IOT-Timestamp: 2026-07-22T08:00:00Z',
    'X-IOT-Delivery: 019f891e-4d2f-77c3-9d23-222dbd8383ee',
    'X-IOT-Signature: sha256=<lowercase-hmac-hex>',
    '',
    '# X-IOT-Signature 仅在配置签名密钥时发送',
].join('\n');
const WEBHOOK_PAYLOAD_EXAMPLE = JSON.stringify(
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
        <div className="rounded-xl border border-separator bg-surface-secondary p-4">
            <div className="mb-2 text-sm font-medium text-foreground">{title}</div>
            <div className="mb-3 text-xs leading-5 text-muted">{description}</div>
            <CopyText
                text={code}
                label="复制示例"
                className="!mb-0 whitespace-pre-wrap rounded-lg bg-console p-3 font-mono text-xs !text-inverse"
            >
                {code}
            </CopyText>
        </div>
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
            <PageTabs
                size="small"
                items={[
                    {
                        key: 'usage-call',
                        label: '数据查询与控制',
                        children: (
                            <div className="space-y-4">
                                <Notice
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
                                <Notice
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
                                <Notice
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
