import { Button } from '@heroui/react/button';
import { useMemo } from 'react';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Notice } from '@/components/ui/feedback';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import { renderEventTypes } from '../delivery/events';
import { deviceSearchText, renderDeviceScope } from '../keys/device_scope';
import type { Access } from '../open_access.types';

export function AccessWebhooksTab({
    webhooks,
    keyword: search,
    loading,
    canEdit,
    canDelete,
    fixedActions,
    deviceMap,
    onEdit,
    onDelete,
}: {
    webhooks: Access.WebhookItem[];
    keyword: string;
    loading: boolean;
    canEdit: boolean;
    canDelete: boolean;
    fixedActions: boolean;
    deviceMap: ReadonlyMap<string, Access.DeviceOption>;
    onEdit: (record: Access.WebhookItem) => void;
    onDelete: (id: string) => Promise<void>;
}) {
    const filteredWebhooks = useMemo(() => {
        const keyword = search.trim().toLowerCase();
        if (!keyword) return webhooks;
        return webhooks.filter((item) =>
            [
                item.name,
                item.url,
                item.accessKeyName,
                item.lastError ?? '',
                item.deviceIds.map((id) => deviceSearchText(deviceMap, id)).join(' '),
            ]
                .join(' ')
                .toLowerCase()
                .includes(keyword)
        );
    }, [search, webhooks, deviceMap]);
    const webhookColumns: ColumnsType<Access.WebhookItem> = [
        { title: '名称', dataIndex: 'name', width: 180 },
        { title: '绑定调用配置', dataIndex: 'accessKeyName', width: 180 },
        {
            title: '回调地址',
            dataIndex: 'url',
            width: 280,
            render: (value: string) => (
                <Tooltip title={value}>
                    <span className="inline-block max-w-[260px] truncate">{value}</span>
                </Tooltip>
            ),
        },
        {
            title: '事件',
            dataIndex: 'eventTypes',
            width: 260,
            render: (value: Access.EventType[]) => renderEventTypes(value),
        },
        {
            title: '继承设备',
            dataIndex: 'deviceIds',
            width: 320,
            render: (value: string[]) => renderDeviceScope(deviceMap, value),
        },
        {
            title: '超时',
            dataIndex: 'timeoutSeconds',
            width: 90,
            render: (value: number) => `${value}s`,
        },
        {
            title: 'TLS',
            dataIndex: 'skipTlsVerify',
            width: 110,
            render: (value: boolean) =>
                value ? (
                    <StatusChip color="warning">跳过验证</StatusChip>
                ) : (
                    <StatusChip color="success">严格验证</StatusChip>
                ),
        },
        {
            title: '状态',
            dataIndex: 'status',
            width: 90,
            render: (value: Access.Status) => <StatusTag status={value} />,
        },
        {
            title: '最近触发',
            dataIndex: 'lastTriggeredAt',
            width: 180,
            render: formatDateTime,
        },
        {
            title: '最近结果',
            key: 'lastResult',
            width: 220,
            render: (_, record) => {
                if (record.lastFailureAt) {
                    return (
                        <Tooltip title={record.lastError || '推送失败'}>
                            <div className="leading-5">
                                <StatusChip color="error" className="!mr-0">
                                    失败
                                </StatusChip>
                                <div className="text-xs text-muted">
                                    {formatDateTime(record.lastFailureAt)}
                                    {record.lastHttpStatus ? ` / ${record.lastHttpStatus}` : ''}
                                </div>
                            </div>
                        </Tooltip>
                    );
                }
                if (record.lastSuccessAt) {
                    return (
                        <div className="leading-5">
                            <StatusChip color="success" className="!mr-0">
                                成功
                            </StatusChip>
                            <div className="text-xs text-muted">
                                {formatDateTime(record.lastSuccessAt)}
                            </div>
                        </div>
                    );
                }
                return '--';
            },
        },
        {
            title: '签名',
            key: 'secret',
            width: 90,
            render: (_, record) =>
                record.hasSecret ? (
                    <StatusChip color="purple">已配置</StatusChip>
                ) : (
                    <StatusChip>未配置</StatusChip>
                ),
        },
        {
            title: '操作',
            key: 'actions',
            width: 160,
            fixed: fixedActions ? 'right' : undefined,
            render: (_, record) => (
                <div className="inline-flex flex-wrap items-center gap-2">
                    {canEdit && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() => onEdit(record)}
                        >
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button
                            variant="danger-soft"
                            onPress={() =>
                                dialog.confirm({
                                    title: `确认删除「${record.name}」吗？`,
                                    content: '删除后将停止该回调地址的事件推送，此操作不可撤销。',
                                    okText: '确定删除',
                                    okButtonProps: { danger: true },
                                    onOk: () => onDelete(record.id),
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
                title="推送规则"
                description="Webhook 按事件类型分发，设备范围继承绑定调用配置；若还没有调用配置，请先创建调用配置。"
            />
            <DataTable<Access.WebhookItem>
                rowKey="id"
                columns={webhookColumns}
                dataSource={filteredWebhooks}
                loading={loading}
                pagination={false}
                scroll={{ x: 1950 }}
            />
        </div>
    );
}
