import { Card, Descriptions } from 'antd';
import type { GB28181 } from '../gb28181.types';
import { displayText, onlineTag, ptzCapabilityTag, remoteEndpoint } from './gb_device_tree';

type SessionDetailsCardProps = {
    selectedDevice?: GB28181.Device;
    selectedChannel?: GB28181.Channel;
    activeSession: GB28181.PreviewStartResult | null;
};
export function SessionDetailsCard({
    selectedDevice,
    selectedChannel,
    activeSession,
}: SessionDetailsCardProps) {
    return (
        <Card size="small" title="当前会话">
            <Descriptions
                size="small"
                column={{ xs: 1, lg: 2 }}
                items={[
                    { key: 'device', label: '设备', children: displayText(selectedDevice?.id) },
                    { key: 'channel', label: '通道', children: displayText(selectedChannel?.id) },
                    { key: 'ptz', label: '云台', children: ptzCapabilityTag(selectedChannel) },
                    {
                        key: 'ip',
                        label: '设备 IP',
                        children: (
                            <span className="tabular-nums">{remoteEndpoint(selectedDevice)}</span>
                        ),
                    },
                    {
                        key: 'status',
                        label: '状态',
                        children: selectedDevice ? onlineTag(selectedDevice.online) : '--',
                    },
                    {
                        key: 'session',
                        label: '会话',
                        children: displayText(activeSession?.session_id),
                    },
                    {
                        key: 'rtp',
                        label: 'RTP',
                        children: (
                            <span className="tabular-nums">
                                {displayText(activeSession?.rtp_port)}
                            </span>
                        ),
                    },
                ]}
            />
        </Card>
    );
}
