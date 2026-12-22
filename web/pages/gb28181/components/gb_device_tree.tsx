import { Button } from '@heroui/react/button';
import { Pencil, Video } from 'lucide-react';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Panel } from '@/components/ui/panel';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { GB28181 } from '../gb28181.types';

export const onlineTag = (online: boolean) => (
    <span className="inline-flex items-center gap-1.5">
        <span
            className={online ? 'size-2 rounded-full bg-success' : 'size-2 rounded-full bg-muted'}
        />
        {online ? '在线' : '离线'}
    </span>
);
export const displayText = (value?: string | number | null) => {
    if (value === undefined || value === null || value === '') return '--';
    return value;
};
export const remoteEndpoint = (device?: GB28181.Device) => {
    if (!device) return '--';
    const ip = device.remote_ip || device.remote_address;
    const port = device.remote_port;
    if (!ip) return '--';
    return port ? `${ip}:${port}` : ip;
};
export const registrationSourceTag = (source?: string) => {
    if (source === 'mock') {
        return <StatusChip color="orange">模拟</StatusChip>;
    }
    return null;
};
export const ptzCapabilityTag = (channel?: GB28181.Channel) => {
    if (!channel || channel.ptz_type === undefined || channel.ptz_type < 0) {
        return <StatusChip>云台未知</StatusChip>;
    }
    return channel.ptz_capable ? (
        <StatusChip color="green">支持云台</StatusChip>
    ) : (
        <StatusChip color="red">无云台</StatusChip>
    );
};

type DeviceStats = {
    onlineDevices: number;
    channelCount: number;
    onlineChannels: number;
};
type DeviceListCardProps = {
    devices: GB28181.Device[];
    filteredDevices: GB28181.Device[];
    selectedDevice?: GB28181.Device;
    stats: DeviceStats;
    loading: boolean;
    canRename: boolean;
    onSelect: (device: GB28181.Device) => void;
    onRename: (device: GB28181.Device) => void;
};
export function DeviceListCard({
    devices,
    filteredDevices,
    selectedDevice,
    stats,
    loading,
    canRename,
    onSelect,
    onRename,
}: DeviceListCardProps) {
    const deviceColumns: ColumnsType<GB28181.Device> = [
        {
            title: '状态',
            dataIndex: 'online',
            width: 78,
            render: (online: boolean) => onlineTag(online),
        },
        {
            title: '设备',
            dataIndex: 'name',
            ellipsis: true,
            render: (name: string, record) => (
                <div className="flex flex-col gap-0.5 min-w-0">
                    <div className="inline-flex items-center gap-1">
                        <strong className="font-semibold">{displayText(name)}</strong>
                        {registrationSourceTag(record.registration_source)}
                        {canRename && (
                            <Tooltip title="编辑摄像头名称">
                                <Button
                                    isIconOnly
                                    variant="ghost"
                                    size="sm"
                                    aria-label={`编辑摄像头 ${name || record.id} 的名称`}
                                    onClick={(event) => {
                                        event.stopPropagation();
                                        onRename(record);
                                    }}
                                >
                                    <Pencil size="1em" />
                                </Button>
                            </Tooltip>
                        )}
                    </div>
                    <span className="text-muted text-xs">{record.id}</span>
                    <span className="text-muted text-xs">IP {remoteEndpoint(record)}</span>
                </div>
            ),
        },
        {
            title: '通道',
            width: 64,
            align: 'right',
            render: (_, record) => record.channels.length,
        },
    ];
    return (
        <Panel
            classNames={{ body: 'flex flex-col' }}
            size="small"
            className="flex h-full min-h-0 flex-col"
            title={
                <div className="inline-flex items-center gap-2">
                    <Video size="1em" />
                    设备列表
                </div>
            }
            extra={
                <StatusChip color="blue">
                    {stats.onlineDevices}/{devices.length}
                </StatusChip>
            }
        >
            <div className="grid grid-cols-2 gap-3 mb-3">
                <div>
                    <div className="text-xs text-muted">设备在线</div>
                    <div className="text-xl font-semibold">
                        {stats.onlineDevices}{' '}
                        <span className="text-sm font-normal text-muted">{`/ ${devices.length}`}</span>
                    </div>
                </div>
                <div>
                    <div className="text-xs text-muted">通道在线</div>
                    <div className="text-xl font-semibold">
                        {stats.onlineChannels}{' '}
                        <span className="text-sm font-normal text-muted">{`/ ${stats.channelCount}`}</span>
                    </div>
                </div>
            </div>
            <div className="min-h-0 flex-1 overflow-auto">
                <DataTable
                    sticky
                    rowKey="id"
                    size="small"
                    columns={deviceColumns}
                    dataSource={filteredDevices}
                    loading={loading}
                    scroll={{ x: 'max-content' }}
                    pagination={{ pageSize: 10, size: 'small' }}
                    selectedKey={selectedDevice?.id}
                    onRowAction={onSelect}
                />
            </div>
        </Panel>
    );
}
