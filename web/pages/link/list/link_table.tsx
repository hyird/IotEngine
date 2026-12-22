import { App, Button, Space, Table, Tag, Tooltip } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useEffect, useState } from 'react';
import { StatusTag } from '@/components/status_tag';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import { LinkDebug } from '../debug/link_debug';
import type { Link } from '../link.types';
import { useLinkDelete } from './list.service';

const tooltipStyles = {
    root: { maxWidth: 'min(480px, calc(100vw - 32px))' },
    container: {
        maxHeight: 'min(320px, calc(100dvh - 32px))',
        overflow: 'auto',
        scrollbarWidth: 'none',
        overscrollBehavior: 'contain',
        whiteSpace: 'normal',
        overflowWrap: 'anywhere',
    },
} as const;
const connectionLabels: Record<
    Link.Connection,
    {
        color: string;
        text: string;
    }
> = {
    stopped: { color: 'default', text: '已停止' },
    listening: { color: 'processing', text: '监听中' },
    connected: { color: 'success', text: '已连接' },
    partial: { color: 'warning', text: '部分连接' },
    connecting: { color: 'warning', text: '连接中' },
    reconnecting: { color: 'warning', text: '重连中' },
    error: { color: 'error', text: '错误' },
};

interface LinkTableProps {
    items: Link.Item[] | undefined;
    loading: boolean;
    canEdit: boolean;
    canDelete: boolean;
    onEdit: (item: Link.Item) => void;
}

export function LinkTable({ items, loading, canEdit, canDelete, onEdit }: LinkTableProps) {
    const [debugLinkId, setDebugLinkId] = useState<string>();
    const { modal } = App.useApp();
    const { containerRef: tableAreaRef, scrollY: tableScrollY } = useTableScrollY();
    useEffect(() => {
        if (items && debugLinkId && !items.some((item) => item.id === debugLinkId))
            setDebugLinkId(undefined);
    }, [items, debugLinkId]);
    const remove = useLinkDelete();
    const onDelete = (record: Link.Item) =>
        modal.confirm({
            title: `确认删除链路「${record.name}」吗？`,
            content: '删除后该链路下的所有设备将无法通信。此操作不可撤销。',
            okText: '确定删除',
            okButtonProps: { danger: true },
            onOk: () => remove.mutate(record.id),
        });
    const columns: ColumnsType<Link.Item> = [
        { title: '链路名称', dataIndex: 'name' },
        {
            title: '模式',
            key: 'mode',
            render: (_, record) =>
                record.endpoint.transport === 'serial' ? '串口' : record.endpoint.mode,
        },
        { title: '协议', dataIndex: 'protocol' },
        {
            title: '监听 / 目标地址',
            key: 'endpoint',
            render: (_, record) =>
                record.execution === 'edge' ? (
                    record.endpoint.transport === 'serial' ? (
                        `${record.endpoint.interface} · ${record.endpoint.baud_rate ?? 9600} · ${record.endpoint.data_bits ?? 8}${record.endpoint.parity === 'even' ? 'E' : record.endpoint.parity === 'odd' ? 'O' : 'N'}${record.endpoint.stop_bits ?? 1}`
                    ) : (
                        `${record.endpoint.interface} · ${record.endpoint.ip}:${record.endpoint.port}`
                    )
                ) : record.endpoint.mode === 'TCP Server' ? (
                    `${record.endpoint.ip}:${record.endpoint.port}`
                ) : (
                    <Tooltip
                        styles={tooltipStyles}
                        title={record.endpoint.targets.map((target) => (
                            <div key={target.id}>
                                {target.name}: {target.ip}:{target.port}
                            </div>
                        ))}
                    >
                        <Tag color="blue">{record.endpoint.targets.length} 个目标</Tag>
                    </Tooltip>
                ),
        },
        {
            title: '启用',
            dataIndex: 'status',
            render: (value: Link.Status) => <StatusTag status={value} />,
        },
        {
            title: '连接状态',
            key: 'conn_status',
            render: (_, record) => {
                if (record.execution === 'edge') return <Tag>由设备配置</Tag>;
                const runtime = record.runtime;
                const state = runtime?.state ?? 'stopped';
                const display = connectionLabels[state] ?? connectionLabels.stopped;
                if (record.endpoint.mode === 'TCP Server' && state === 'listening') {
                    const clientCount = (
                        <Tag color="blue" className={runtime?.clientCount ? 'cursor-pointer' : ''}>
                            {runtime?.clientCount ?? 0} 客户端
                        </Tag>
                    );
                    return (
                        <Space size={4}>
                            <Tag color={display.color}>{display.text}</Tag>
                            {runtime?.clientCount ? (
                                <Tooltip
                                    styles={tooltipStyles}
                                    title={
                                        <div>
                                            <div className="mb-1 font-medium">已连接客户端：</div>
                                            {runtime.clients?.map((endpoint) => (
                                                <div key={endpoint}>{endpoint}</div>
                                            ))}
                                        </div>
                                    }
                                >
                                    {clientCount}
                                </Tooltip>
                            ) : (
                                clientCount
                            )}
                        </Space>
                    );
                }
                if (record.endpoint.mode === 'TCP Client') {
                    const enabledTargets = record.endpoint.targets.filter(
                        (target) => target.status === 'enabled'
                    );
                    return (
                        <Space size={4}>
                            <Tooltip
                                styles={tooltipStyles}
                                title={enabledTargets.map((target) => (
                                    <div key={target.id}>
                                        {target.name}（{target.ip}:{target.port}）：
                                        {connectionLabels[target.runtime?.state ?? 'stopped'].text}
                                        {target.runtime?.error ? `（${target.runtime.error}）` : ''}
                                        {target.runtime?.lastActivityAt
                                            ? `，最后活动 ${formatDateTime(target.runtime.lastActivityAt)}`
                                            : ''}
                                    </div>
                                ))}
                            >
                                <Tag color={display.color}>{display.text}</Tag>
                            </Tooltip>
                            <Tag color="blue">
                                {runtime?.clientCount ?? 0}/{enabledTargets.length} 服务端
                            </Tag>
                        </Space>
                    );
                }
                return <Tag color={display.color}>{display.text}</Tag>;
            },
        },
        {
            title: '创建时间',
            dataIndex: 'created_at',
            width: 180,
            render: (value: string) => formatDateTime(value),
        },
        {
            title: '操作',
            key: 'actions',
            width: 180,
            fixed: 'right',
            render: (_, record) => (
                <Space>
                    {canEdit && (
                        <LinkDebug
                            item={record}
                            open={debugLinkId === record.id}
                            onOpen={() => setDebugLinkId(record.id)}
                            onClose={() =>
                                setDebugLinkId((current) =>
                                    current === record.id ? undefined : current
                                )
                            }
                        />
                    )}
                    {canEdit && record.execution !== 'edge' && (
                        <Button type="link" onClick={() => onEdit(record)}>
                            编辑
                        </Button>
                    )}
                    {canDelete && record.execution !== 'edge' && (
                        <Button type="link" danger onClick={() => onDelete(record)}>
                            删除
                        </Button>
                    )}
                </Space>
            ),
        },
    ];
    return (
        <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
            <Table<Link.Item>
                rowKey="id"
                columns={columns}
                dataSource={items}
                loading={loading}
                pagination={false}
                size="middle"
                scroll={{ x: 'max-content', y: tableScrollY }}
            />
        </div>
    );
}
