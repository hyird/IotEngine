import { GlobalOutlined } from '@ant-design/icons';
import { Button, Flex, Table, Tag, Tooltip } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useContext } from 'react';
import { HelpTip } from '@/components/help_tip';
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
        render: (value) => <Tag color={value ? 'success' : 'default'}>{value ? 'UP' : 'DOWN'}</Tag>,
    },
    {
        title: '类型',
        render: (_, item) => (item.bridge ? `网桥 ${item.bridgePorts.join(', ')}` : '网口'),
    },
];

export function PhysicalInterfaces({ interfaces }: { interfaces: Edge.NetworkInterface[] }) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    return (
        <Table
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
                <Tag color={value ? 'success' : 'default'}>{value ? 'UP' : 'DOWN'}</Tag>
            ),
        },
    ];
    return (
        <>
            <Flex justify="space-between" align="center" gap={12} className="mb-3">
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
                                icon={<GlobalOutlined />}
                                disabled={!supported}
                                onClick={() => onNetworkManager(detail)}
                            >
                                管理网络接口
                            </Button>
                        </span>
                    </Tooltip>
                )}
            </Flex>
            <Table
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
