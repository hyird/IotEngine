import { useMemo } from 'react';
import { Panel } from '@/components/ui/panel';
import type { Access } from '../open_access.types';

export function AccessSummary({
    accessKeys,
    webhooks,
    logTotal,
}: {
    accessKeys: Access.KeyItem[];
    webhooks: Access.WebhookItem[];
    logTotal: number;
}) {
    const { coveredDeviceCount, accessKeyEnabledCount } = useMemo(() => {
        const devices = new Set<string>();
        let enabled = 0;
        for (const key of accessKeys) {
            if (key.status === 'enabled') enabled++;
            for (const id of key.deviceIds) devices.add(id);
        }
        return { coveredDeviceCount: devices.size, accessKeyEnabledCount: enabled };
    }, [accessKeys]);
    const webhooksTotal = webhooks.length;
    const webhooksCount = useMemo(
        () => webhooks.reduce((count, item) => (item.status === 'enabled' ? count + 1 : count), 0),
        [webhooks]
    );
    return (
        <div className="mb-4 grid gap-4 md:grid-cols-2 xl:grid-cols-4">
            <Panel size="small" className="border-separator">
                <div className="text-xs uppercase tracking-[0.2em] text-muted">调用配置</div>
                <div className="mt-2 text-3xl font-semibold text-foreground">
                    {accessKeys.length}
                </div>
                <div className="mt-2 text-sm text-muted">
                    启用 {accessKeyEnabledCount} / 总数 {accessKeys.length}
                </div>
            </Panel>
            <Panel size="small" className="border-separator">
                <div className="text-xs uppercase tracking-[0.2em] text-muted">Webhook</div>
                <div className="mt-2 text-3xl font-semibold text-foreground">{webhooksTotal}</div>
                <div className="mt-2 text-sm text-muted">
                    启用 {webhooksCount} / 总数 {webhooksTotal}
                </div>
            </Panel>
            <Panel size="small" className="border-separator">
                <div className="text-xs uppercase tracking-[0.2em] text-muted">设备覆盖</div>
                <div className="mt-2 text-3xl font-semibold text-foreground">
                    {coveredDeviceCount}
                </div>
                <div className="mt-2 text-sm text-muted">
                    当前所有调用配置共覆盖 {coveredDeviceCount} 台设备
                </div>
            </Panel>
            <Panel size="small" className="border-separator">
                <div className="text-xs uppercase tracking-[0.2em] text-muted">调用记录</div>
                <div className="mt-2 text-3xl font-semibold text-foreground">{logTotal}</div>
                <div className="mt-2 text-sm text-muted">
                    包含主动调用、Webhook 与 MQTT 推送结果
                </div>
            </Panel>
        </div>
    );
}
