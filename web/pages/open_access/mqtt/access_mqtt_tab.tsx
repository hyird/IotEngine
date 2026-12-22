import { Button } from '@heroui/react/button';
import { useMemo } from 'react';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Notice } from '@/components/ui/feedback';
import { formatDateTime } from '@/utils/date_time';
import { renderEventTypes } from '../delivery/events';
import type { Access } from '../open_access.types';

export function AccessMqttTab({
    items,
    keyword: search,
    loading,
    canEdit,
    canDelete,
    fixedActions,
    onEdit,
    onDelete,
}: {
    items: Access.MqttItem[];
    keyword: string;
    loading: boolean;
    canEdit: boolean;
    canDelete: boolean;
    fixedActions: boolean;
    onEdit: (row: Access.MqttItem) => void;
    onDelete: (id: string) => Promise<void>;
}) {
    const filteredMqtt = useMemo(() => {
        const keyword = search.trim().toLowerCase();
        if (!keyword) return items;
        return items.filter((row) =>
            [row.name, row.brokerUrl, row.accessKeyName].some((value) =>
                value.toLowerCase().includes(keyword)
            )
        );
    }, [search, items]);
    const mqttColumns: ColumnsType<Access.MqttItem> = [
        {
            title: '名称 / 调用配置',
            key: 'name',
            width: 210,
            render: (_, row) => (
                <>
                    <div>{row.name}</div>
                    <span className="text-muted">{row.accessKeyName}</span>
                </>
            ),
        },
        {
            title: 'Broker / Topic',
            key: 'broker',
            width: 320,
            render: (_, row) => (
                <>
                    <div className="break-all">{row.brokerUrl}</div>
                    <span className="text-muted">{'iot/{deviceId}（固定）'}</span>
                </>
            ),
        },
        {
            title: '状态',
            dataIndex: 'status',
            width: 100,
            render: (value: Access.Status) => <StatusTag status={value} />,
        },
        { title: '事件', dataIndex: 'eventTypes', width: 240, render: renderEventTypes },
        { title: '最近成功', dataIndex: 'lastSuccessAt', width: 180, render: formatDateTime },
        { title: '最近失败', dataIndex: 'lastFailureAt', width: 180, render: formatDateTime },
        {
            title: '错误',
            dataIndex: 'lastError',
            width: 260,
            render: (value: string | null) => value || '--',
        },
        {
            title: '操作',
            key: 'actions',
            width: 160,
            fixed: fixedActions ? 'right' : undefined,
            render: (_, row) => (
                <div className="inline-flex items-center gap-2">
                    {canEdit && (
                        <Button className="text-accent" variant="ghost" onPress={() => onEdit(row)}>
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button
                            variant="danger-soft"
                            onPress={() =>
                                dialog.confirm({
                                    title: '删除 MQTT 推送？',
                                    content: row.name,
                                    okButtonProps: { danger: true },
                                    onOk: () => onDelete(row.id),
                                })
                            }
                        >
                            删除
                        </Button>
                    )}
                </div>
            ),
        },
    ];
    return (
        <div className="space-y-4">
            <Notice
                type="info"
                showIcon
                title="MQTT 事件推送"
                description="推送授权设备的数据、图片、命令状态和告警。QoS 1 确认成功后完成投递，失败自动重试；可手动刷新查看结果。"
            />
            <DataTable<Access.MqttItem>
                rowKey="id"
                columns={mqttColumns}
                loading={loading}
                dataSource={filteredMqtt}
                pagination={false}
                scroll={{ x: 1650 }}
            />
        </div>
    );
}
