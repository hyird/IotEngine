import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import type { Link } from '../../link/link.types';
import type { Device, EdgeStatus } from '../device.types';

const edgeNodeLabel = (device: Device.Overview) =>
    device.edge_node_name || device.edge_node_imei || device.edge_node_id || '未绑定节点';
const edgeEndpointLabel = (device: Device.Overview) => {
    if (device.edge_transport === 'io') return '外部 IO';
    if (device.edge_transport === 'serial') {
        const port = device.edge_interface?.replace(/^\/dev\//, '') || '-';
        const baud = device.serial_baud_rate ?? 9600;
        const dataBits = device.serial_data_bits ?? 8;
        const stopBits = device.serial_stop_bits ?? 1;
        const parity =
            device.serial_parity === 'even' ? 'E' : device.serial_parity === 'odd' ? 'O' : 'N';
        return `串口/${port}·${baud}·${dataBits}${parity}${stopBits}`;
    }
    if (device.edge_transport === 'tcp') {
        const mode =
            device.edge_mode === 'TCP Client'
                ? 'TCPC'
                : device.edge_mode === 'TCP Server'
                  ? 'TCPS'
                  : device.edge_mode || 'TCP';
        const address =
            device.edge_ip && device.edge_port ? `${device.edge_ip}:${device.edge_port}` : '-';
        return `网口/${mode}·${address}`;
    }
    return '边缘链路未配置';
};

type TcpRuntimeStatus = EdgeStatus | Link.Runtime;
const tcpRuntimeStatus = (
    device: Device.Overview,
    link?: Link.Item
): TcpRuntimeStatus | undefined => {
    if (device.edge_node_id) return device.edgeStatus;
    if (device.link_mode === 'TCP Server' && device.connected !== undefined) {
        return {
            reason: link?.runtime?.error || link?.runtime?.reason,
            lastActivityAt: link?.runtime?.lastActivityAt,
            state: device.connected ? 'connected' : 'disconnected',
        };
    }
    if (device.target_id) {
        const target = link?.endpoint.targets.find((item) => item.id === device.target_id);
        if (target?.runtime) return target.runtime;
    }
    if (link?.runtime) return link.runtime;
    if (device.connected !== undefined)
        return { state: device.connected ? 'connected' : 'disconnected' };
    return undefined;
};

const labelMap: Record<string, string> = {
    online: '已连接',
    connected: '已连接',
    listening: '监听中',
    partial: '部分连接',
    connecting: '重连中',
    reconnecting: '重连中',
    offline: '已断开',
    disconnected: '已断开',
    stopped: '已断开',
    idle: '已断开',
    error: '已断开',
    failed: '已断开',
};

const tcpStateText = (status?: TcpRuntimeStatus, mode?: string) => {
    const state = status?.state?.trim();
    const clientCount = status?.clientCount ?? 0;
    if (!state) return 'TCP状态：未知';
    const label = labelMap[state.toLowerCase()] ?? state;
    const clients = mode === 'TCP Server' && clientCount > 0 ? `·${clientCount}连接` : '';
    return `TCP状态：${label}${clients}`;
};

const tcpStateColor = (status?: TcpRuntimeStatus) => {
    const state = status?.state?.toLowerCase();
    if (!state) return 'default';
    if (['online', 'connected'].includes(state)) return 'green';
    if (['listening', 'partial', 'connecting', 'reconnecting'].includes(state)) return 'processing';
    if (['error', 'failed'].includes(state)) return 'red';
    return 'default';
};

export function DeviceConnection({ device, link }: { device: Device.Overview; link?: Link.Item }) {
    const isTcp = device.edge_node_id ? device.edge_transport === 'tcp' : !!device.link_id;
    const tcpStatus = isTcp ? tcpRuntimeStatus(device, link) : undefined;
    const registrationConfigured =
        !device.edge_node_id &&
        device.link_mode === 'TCP Server' &&
        device.registration?.mode !== undefined &&
        device.registration.mode !== 'OFF' &&
        !!device.registration.content?.trim();
    const reportTime = formatDateTime(device.reportTime);
    return (
        <div className="flex w-full min-w-0 flex-col gap-0.5">
            <div className="flex w-full min-w-0 flex-wrap items-center gap-1">
                {device.edge_node_id ? (
                    <>
                        <StatusChip
                            color="blue"
                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                        >
                            边缘：{edgeNodeLabel(device)}
                        </StatusChip>
                        <StatusChip
                            color="cyan"
                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                        >
                            {edgeEndpointLabel(device)}
                        </StatusChip>
                    </>
                ) : (
                    <StatusChip
                        color="blue"
                        className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                    >
                        {device.link_name || '未绑定连接'}
                    </StatusChip>
                )}
                {isTcp && (
                    <Tooltip title={tcpStatus?.reason || undefined}>
                        <StatusChip
                            color={tcpStateColor(tcpStatus)}
                            className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                        >
                            {tcpStateText(
                                tcpStatus,
                                device.edge_node_id ? device.edge_mode : device.link_mode
                            )}
                        </StatusChip>
                    </Tooltip>
                )}
                {registrationConfigured && (
                    <StatusChip
                        color={device.connected ? 'green' : 'default'}
                        className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                    >
                        注册：{device.connected ? '已注册' : '未注册'}
                    </StatusChip>
                )}
                <StatusChip
                    color="purple"
                    className="!mr-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                >
                    {device.protocol_name || device.protocol_type || '未配置协议'}
                </StatusChip>
            </div>
            <div
                className="truncate text-[11px] leading-3.5 text-muted"
                title={`上报时间：${reportTime}`}
            >
                上报时间：{reportTime}
            </div>
        </div>
    );
}
