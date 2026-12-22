import { Panel } from '@/components/ui/panel';
import { StatusChip } from '@/components/ui/status';
import type { DeviceStats } from './use_device_groups';

const metrics = [
    {
        label: '设备总数',
        className: 'text-accent',
        tag: 'blue',
        field: 'total',
    },
    {
        label: '在线设备',
        className: 'text-success',
        tag: 'green',
        field: 'online',
    },
    {
        label: '离线设备',
        className: 'text-danger',
        tag: 'red',
        field: 'offline',
    },
    {
        label: '已启用',
        className: 'text-secondary',
        tag: 'default',
        field: 'enabled',
    },
] as const;

export function DeviceStatistics({
    stats,
    protocolStatsEntries,
}: {
    stats: DeviceStats;
    protocolStatsEntries: [string, DeviceStats][];
}) {
    return (
        <div className="mb-2.5 grid grid-cols-2 gap-2 xl:grid-cols-4">
            {metrics.map((item) => (
                <Panel
                    key={item.label}
                    size="small"
                    className="min-w-0"
                    classNames={{ body: '!px-3 !py-2' }}
                >
                    <div className="flex items-center justify-between mb-1">
                        <span className="text-xs text-muted">{item.label}</span>
                        <span
                            className={`text-base font-semibold leading-5 tabular-nums ${item.className}`}
                        >
                            {stats[item.field]}
                            {item.field !== 'total' && (
                                <span className="text-xs font-normal text-muted">
                                    /{stats.total}
                                </span>
                            )}
                        </span>
                    </div>
                    <div className="flex flex-wrap gap-1">
                        {protocolStatsEntries.map(([protocol, protocolStats]) => (
                            <StatusChip
                                key={protocol}
                                color={item.tag}
                                className="!m-0 !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                            >
                                {protocol}: {protocolStats[item.field]}
                                {item.field !== 'total' && `/${protocolStats.total}`}
                            </StatusChip>
                        ))}
                    </div>
                </Panel>
            ))}
        </div>
    );
}
