import { DetailsList } from '@/components/ui/panel';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import { statusTag } from '../components/status_tag';
import type { Edge } from '../edge_node.types';
import { formatBytes, trafficPair } from '../logic/node_format';

export function EdgeOverview({ detail }: { detail: Edge.Node }) {
    return (
        <div className="max-h-[34vh] shrink-0 overflow-y-auto">
            <DetailsList
                bordered
                column={{ xs: 1, sm: 2, lg: 3 }}
                styles={{
                    label: { padding: '4px 6px', fontSize: 12 },
                    content: {
                        padding: '4px 6px',
                        fontSize: 12,
                        overflowWrap: 'anywhere',
                    },
                }}
                items={[
                    {
                        key: 'imei',
                        label: 'IMEI',
                        children: <span className="tabular-nums">{detail.imei}</span>,
                    },
                    {
                        key: 'iccid',
                        label: 'ICCID',
                        children: (
                            <span className="break-all font-mono">
                                {detail.mobile.iccid || '-'}
                            </span>
                        ),
                    },
                    {
                        key: 'status',
                        label: '状态',
                        children: (
                            <>
                                {statusTag(detail.enrollmentStatus)}{' '}
                                {detail.status.online ? (
                                    <StatusChip color="success">在线</StatusChip>
                                ) : (
                                    <StatusChip>离线</StatusChip>
                                )}
                            </>
                        ),
                    },
                    { key: 'model', label: '型号', children: detail.model || '-' },
                    {
                        key: 'softwareVersion',
                        label: '软件版本',
                        children: detail.softwareVersion || '-',
                    },
                    {
                        key: 'architecture',
                        label: '架构',
                        children: detail.architecture || '-',
                    },
                    {
                        key: 'openwrt',
                        label: 'OpenWrt',
                        children: detail.openwrtRelease || '-',
                    },
                    {
                        key: 'outbox',
                        label: '待上报队列',
                        children: (
                            <span className="tabular-nums">
                                {detail.status.outbox.records} 条 /{' '}
                                {formatBytes(detail.status.outbox.bytes)}
                            </span>
                        ),
                    },
                    {
                        key: 'dailyTraffic',
                        label: '今日流量',
                        children: (
                            <span className="tabular-nums">
                                {trafficPair(detail.status.tcpTraffic, 'daily')}
                            </span>
                        ),
                    },
                    {
                        key: 'monthlyTraffic',
                        label: '本月流量',
                        children: (
                            <span className="tabular-nums">
                                {trafficPair(detail.status.tcpTraffic, 'monthly')}
                            </span>
                        ),
                    },
                    {
                        key: 'dailyVpn',
                        label: '今日 VPN',
                        children: (
                            <span className="tabular-nums">
                                {trafficPair(detail.status.vpnTraffic, 'daily')}
                            </span>
                        ),
                    },
                    {
                        key: 'monthlyVpn',
                        label: '本月 VPN',
                        children: (
                            <span className="tabular-nums">
                                {trafficPair(detail.status.vpnTraffic, 'monthly')}
                            </span>
                        ),
                    },
                    {
                        key: 'ttyd',
                        label: 'ttyd',
                        children: detail.capability.terminal ? (
                            <StatusChip color="success">已检测</StatusChip>
                        ) : (
                            <StatusChip>未安装</StatusChip>
                        ),
                    },
                    {
                        key: 'lastSeen',
                        label: '最近上报',
                        children: (
                            <span className="tabular-nums">
                                {formatDateTime(detail.status.lastSeenAt)}
                            </span>
                        ),
                    },
                ]}
            />
        </div>
    );
}
