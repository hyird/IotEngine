import { Button } from '@heroui/react/button';
import { Globe } from 'lucide-react';
import { useContext } from 'react';
import { HelpTip } from '@/components/help_tip';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import { dhcpServerColumn, normalizeReportedNetwork } from './interfaces';

const interfaceColumns: ColumnsType<Edge.NetworkInterface> = [
    { title: '接口', dataIndex: 'name' },
    { title: 'MAC', dataIndex: 'mac', render: (value) => value || '-' },
    {
        title: 'IPv4',
        render: (_, item) => (item.ipv4 ? `${item.ipv4}/${item.prefixLength}` : '-'),
    },
    {
        title: '状态',
        dataIndex: 'up',
        render: (value) => (
            <StatusChip color={value ? 'success' : 'default'}>{value ? 'UP' : 'DOWN'}</StatusChip>
        ),
    },
    {
        title: '类型',
        render: (_, item) => (item.bridge ? `网桥 ${item.bridgePorts.join(', ')}` : '网口'),
    },
];

export function PhysicalInterfaces({ interfaces }: { interfaces: Edge.NetworkInterface[] }) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    return (
        <DataTable
            rowKey="name"
            size="small"
            pagination={false}
            columns={interfaceColumns}
            dataSource={interfaces}
            sticky={sticky}
            scroll={{ x: 'max-content' }}
        />
    );
}

export function EdgeNetworks({
    detail,
    canConfig,
    onNetworkManager,
}: {
    detail: Edge.Node;
    canConfig: boolean;
    onNetworkManager: (node: Edge.Node) => void;
}) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    const supported =
        detail.capability.networkConfig && detail.capability.networkConfigVersion >= 3;
    const networkInfoColumns: ColumnsType<Edge.Network> = [
        { title: '逻辑接口', dataIndex: 'name', width: 120 },
        {
            title: '地址方式',
            dataIndex: 'mode',
            width: 100,
            render: (value: Edge.Network['mode']) =>
                value === 'dhcp' ? 'DHCP' : value === 'static' ? '静态 IPv4' : '-',
        },
        {
            title: '网卡 / 网桥成员',
            render: (_, item) => {
                const binding = normalizeReportedNetwork(item, detail.interfaces ?? []);
                return binding.bridge
                    ? binding.bridgePorts.join(', ') || '-'
                    : binding.device || '-';
            },
        },
        {
            title: 'IPv4',
            render: (_, item) => (item.ipv4 ? `${item.ipv4}/${item.prefixLength}` : '-'),
        },
        ...((detail.capability.networkConfigVersion ?? 0) >= 4 ? [dhcpServerColumn] : []),
        {
            title: '状态',
            dataIndex: 'up',
            width: 80,
            render: (value) => (
                <StatusChip color={value ? 'success' : 'default'}>
                    {value ? 'UP' : 'DOWN'}
                </StatusChip>
            ),
        },
    ];
    return (
        <>
            <div className="flex items-center justify-between gap-3 mb-3">
                <HelpTip title="查看逻辑接口及其物理网卡绑定关系" />
                {detail.enrollmentStatus === 'approved' && canConfig && (
                    <Tooltip
                        title={
                            supported
                                ? '集中编辑并原子下发网络配置'
                                : `节点代理 ${detail.softwareVersion || '当前版本'} 过旧，请升级至 0.3.70`
                        }
                    >
                        <span>
                            <Button
                                variant="outline"
                                isDisabled={!supported}
                                onPress={() => onNetworkManager(detail)}
                            >
                                <Globe size="1em" />
                                管理网络接口
                            </Button>
                        </span>
                    </Tooltip>
                )}
            </div>
            <DataTable
                rowKey="name"
                size="small"
                pagination={false}
                columns={networkInfoColumns}
                dataSource={detail.networks ?? []}
                sticky={sticky}
                scroll={{ x: 'max-content' }}
            />
        </>
    );
}
