import { Card, Flex, Tag } from 'antd';
import type { DeviceStats } from './use_device_groups';

const metrics = [
    {
        label: '设备总数',
        className: 'text-blue-600',
        tag: 'blue',
        field: 'total',
    },
    {
        label: '在线设备',
        className: 'text-green-600',
        tag: 'green',
        field: 'online',
    },
    {
        label: '离线设备',
        className: 'text-red-500',
        tag: 'red',
        field: 'offline',
    },
    {
        label: '已启用',
        className: 'text-slate-700',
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
                <Card
                    key={item.label}
                    size="small"
                    className="min-w-0"
                    classNames={{ body: '!px-3 !py-2' }}
                >
                    <Flex justify="space-between" align="center" className="mb-1">
                        <span className="text-xs text-slate-500">{item.label}</span>
                        <span
                            className={`text-base font-semibold leading-5 tabular-nums ${item.className}`}
                        >
                            {stats[item.field]}
                            {item.field !== 'total' && (
                                <span className="text-xs font-normal text-slate-400">
                                    /{stats.total}
                                </span>
                            )}
                        </span>
                    </Flex>
                    <Flex gap={4} wrap>
                        {protocolStatsEntries.map(([protocol, protocolStats]) => (
                            <Tag
                                key={protocol}
                                color={item.tag}
                                className="!m-0 !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                            >
                                {protocol}: {protocolStats[item.field]}
                                {item.field !== 'total' && `/${protocolStats.total}`}
                            </Tag>
                        ))}
                    </Flex>
                </Card>
            ))}
        </div>
    );
}
