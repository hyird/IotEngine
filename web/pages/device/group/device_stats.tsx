import { Flex, Tag } from 'antd';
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
        <div className="mb-4 grid grid-cols-2 gap-3 rounded-lg bg-slate-50 p-3 lg:grid-cols-4">
            {metrics.map((item) => (
                <div key={item.field} className="min-w-0">
                    <div className="text-sm text-slate-600">{item.label}</div>
                    <div className={`text-xl font-semibold tabular-nums ${item.className}`}>
                        {stats[item.field]}
                    </div>
                    {protocolStatsEntries.length > 0 && (
                        <Flex gap={4} wrap className="mt-1">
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
                    )}
                </div>
            ))}
        </div>
    );
}
