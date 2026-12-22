import { Card } from 'antd';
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
        <div className="mb-4 grid gap-4 md:grid-cols-2 xl:grid-cols-4">
            <Card size="small" className="border-slate-200">
                <div className="text-xs uppercase tracking-[0.2em] text-slate-400">调用配置</div>
                <div className="mt-2 text-3xl font-semibold text-slate-900">
                    {accessKeys.length}
                </div>
                <div className="mt-2 text-sm text-slate-500">
                    启用 {accessKeyEnabledCount} / 总数 {accessKeys.length}
                </div>
            </Card>
            <Card size="small" className="border-slate-200">
                <div className="text-xs uppercase tracking-[0.2em] text-slate-400">Webhook</div>
                <div className="mt-2 text-3xl font-semibold text-slate-900">{webhooksTotal}</div>
                <div className="mt-2 text-sm text-slate-500">
                    启用 {webhooksCount} / 总数 {webhooksTotal}
                </div>
            </Card>
            <Card size="small" className="border-slate-200">
                <div className="text-xs uppercase tracking-[0.2em] text-slate-400">设备覆盖</div>
                <div className="mt-2 text-3xl font-semibold text-slate-900">
                    {coveredDeviceCount}
                </div>
                <div className="mt-2 text-sm text-slate-500">
                    当前所有调用配置共覆盖 {coveredDeviceCount} 台设备
                </div>
            </Card>
            <Card size="small" className="border-slate-200">
                <div className="text-xs uppercase tracking-[0.2em] text-slate-400">调用记录</div>
                <div className="mt-2 text-3xl font-semibold text-slate-900">{logTotal}</div>
                <div className="mt-2 text-sm text-slate-500">
                    包含主动调用、Webhook 与 MQTT 推送结果
                </div>
            </Card>
        </div>
    );
}
