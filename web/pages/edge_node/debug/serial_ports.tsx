import { Button, Table, Tooltip } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useContext } from 'react';
import { usePermissions } from '@/hooks/use_permission';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';

export interface SerialTarget {
    nodeId: string;
    path: string;
    title: string;
}
export function SerialPorts({
    detail,
    onSerialDebug,
}: {
    detail: Edge.Node;
    onSerialDebug: (target: SerialTarget) => void;
}) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    const { has } = usePermissions();
    const canTerminal = has('iot:edge:terminal');
    const serialColumns: ColumnsType<Edge.SerialPort> = [
        { title: '串口', dataIndex: 'path' },
        { title: '名称', dataIndex: 'displayName' },
        { title: '可读写', dataIndex: 'available', render: (value) => (value ? '是' : '否') },
        { title: 'RS485', dataIndex: 'rs485', render: (value) => (value ? '是' : '未确认') },
        {
            title: '操作',
            width: 100,
            render: (_, port) =>
                canTerminal && (
                    <Tooltip
                        title={
                            !detail.capability.serialDebug
                                ? '需要支持串口调试的新版固件'
                                : !detail.status.online
                                  ? '节点离线'
                                  : !port.available
                                    ? '串口不可用'
                                    : undefined
                        }
                    >
                        <Button
                            type="link"
                            size="small"
                            disabled={
                                !detail.capability.serialDebug ||
                                !detail.status.online ||
                                !port.available
                            }
                            onClick={() =>
                                onSerialDebug({
                                    nodeId: detail.id,
                                    path: port.path,
                                    title: detail.name || detail.imei,
                                })
                            }
                        >
                            串口调试
                        </Button>
                    </Tooltip>
                ),
        },
    ];
    return (
        <Table
            rowKey="path"
            size="small"
            pagination={false}
            columns={serialColumns}
            dataSource={detail.serialPorts ?? []}
            sticky={sticky}
            scroll={{ x: 'max-content' }}
        />
    );
}
