import { EditOutlined, VideoCameraOutlined } from '@ant-design/icons';
import { Badge, Button, Card, Space, Statistic, Table, Tag, Tooltip, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { GB28181 } from '../gb28181.types';

const { Text } = Typography;

export const onlineTag = (online: boolean) => (
    <Badge status={online ? 'processing' : 'default'} text={online ? '在线' : '离线'} />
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
        return <Tag color="orange">模拟</Tag>;
    }
    return null;
};
export const ptzCapabilityTag = (channel?: GB28181.Channel) => {
    if (!channel || channel.ptz_type === undefined || channel.ptz_type < 0) {
        return <Tag>云台未知</Tag>;
    }
    return channel.ptz_capable ? <Tag color="green">支持云台</Tag> : <Tag color="red">无云台</Tag>;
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
                <Space orientation="vertical" size={2} className="min-w-0">
                    <Space size={4}>
                        <Text strong>{displayText(name)}</Text>
                        {registrationSourceTag(record.registration_source)}
                        {canRename && (
                            <Tooltip title="编辑摄像头名称">
                                <Button
                                    type="text"
                                    size="small"
                                    icon={<EditOutlined />}
                                    aria-label={`编辑摄像头 ${name || record.id} 的名称`}
                                    onClick={(event) => {
                                        event.stopPropagation();
                                        onRename(record);
                                    }}
                                />
                            </Tooltip>
                        )}
                    </Space>
                    <Text type="secondary" className="text-xs">
                        {record.id}
                    </Text>
                    <Text type="secondary" className="text-xs">
                        IP {remoteEndpoint(record)}
                    </Text>
                </Space>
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
        <Card
            size="small"
            className="flex h-full min-h-0 flex-col [&_.ant-card-body]:flex [&_.ant-card-body]:min-h-0 [&_.ant-card-body]:flex-1 [&_.ant-card-body]:flex-col"
            title={
                <Space>
                    <VideoCameraOutlined />
                    设备列表
                </Space>
            }
            extra={
                <Tag color="blue">
                    {stats.onlineDevices}/{devices.length}
                </Tag>
            }
        >
            <div className="grid grid-cols-2 gap-3 mb-3">
                <Statistic
                    title="设备在线"
                    value={stats.onlineDevices}
                    suffix={`/ ${devices.length}`}
                    styles={{ content: { fontSize: 20 } }}
                />
                <Statistic
                    title="通道在线"
                    value={stats.onlineChannels}
                    suffix={`/ ${stats.channelCount}`}
                    styles={{ content: { fontSize: 20 } }}
                />
            </div>
            <div className="min-h-0 flex-1 overflow-auto">
                <Table
                    sticky
                    rowKey="id"
                    size="small"
                    columns={deviceColumns}
                    dataSource={filteredDevices}
                    loading={loading}
                    scroll={{ x: 'max-content' }}
                    pagination={{ pageSize: 10, size: 'small' }}
                    onRow={(record) => ({
                        onClick: () => onSelect(record),
                        className:
                            record.id === selectedDevice?.id
                                ? 'cursor-pointer bg-blue-50'
                                : 'cursor-pointer',
                    })}
                />
            </div>
        </Card>
    );
}
