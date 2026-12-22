import { Statistic } from 'antd';
import { useMemo } from 'react';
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
        <div className="mb-4 grid grid-cols-2 gap-3 rounded-lg bg-slate-50 p-3 tabular-nums md:grid-cols-4">
            <Statistic
                title="调用配置"
                value={accessKeys.length}
                suffix={
                    <span className="text-xs text-slate-500">已启用 {accessKeyEnabledCount}</span>
                }
            />
            <Statistic
                title="Webhook"
                value={webhooksTotal}
                suffix={<span className="text-xs text-slate-500">已启用 {webhooksCount}</span>}
            />
            <Statistic title="覆盖设备" value={coveredDeviceCount} />
            <Statistic title="调用记录" value={logTotal} />
        </div>
    );
}
