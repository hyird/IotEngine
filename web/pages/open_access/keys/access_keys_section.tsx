import { Button } from '@heroui/react/button';
import { RefreshCw } from 'lucide-react';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Notice } from '@/components/ui/feedback';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import type { Access } from '../open_access.types';
import { renderDeviceScope } from './device_scope';

const SCOPE_OPTIONS: Array<{
    shortLabel: string;
    value: Access.Scope;
    color: string;
}> = [
    { shortLabel: '实时', value: 'device:realtime', color: 'blue' },
    { shortLabel: '历史', value: 'device:history', color: 'gold' },
    { shortLabel: '控制', value: 'device:command', color: 'purple' },
    { shortLabel: '告警', value: 'alert:read', color: 'red' },
];

function renderScopes(scopes: Access.Scope[]) {
    return (
        <div className="inline-flex flex-wrap items-center gap-1">
            {SCOPE_OPTIONS.filter((item) => scopes.includes(item.value)).map((item) => (
                <StatusChip key={item.value} color={item.color}>
                    {item.shortLabel}
                </StatusChip>
            ))}
        </div>
    );
}

export function AccessKeysSection({
    accessKeys,
    loading,
    canAdd,
    canEdit,
    canDelete,
    fixedActions,
    deviceMap,
    onEdit,
    onRotate,
    onDelete,
}: {
    accessKeys: Access.KeyItem[];
    loading: boolean;
    canAdd: boolean;
    canEdit: boolean;
    canDelete: boolean;
    fixedActions: boolean;
    deviceMap: ReadonlyMap<string, Access.DeviceOption>;
    onEdit: (record: Access.KeyItem) => void;
    onRotate: (id: string) => Promise<void>;
    onDelete: (id: string) => Promise<void>;
}) {
    const accessKeyColumns: ColumnsType<Access.KeyItem> = [
        { title: '名称', dataIndex: 'name', width: 180 },
        {
            title: '认证 Key 前缀',
            dataIndex: 'accessKeyPrefix',
            width: 180,
            render: (value: string) => (
                <code className="rounded bg-default px-1 py-0.5 font-mono text-xs font-mono text-xs">
                    {value}
                </code>
            ),
        },
        {
            title: '状态',
            dataIndex: 'status',
            width: 90,
            render: (value: Access.Status) => <StatusTag status={value} />,
        },
        {
            title: '访问权限',
            dataIndex: 'scopes',
            width: 240,
            render: (value: Access.Scope[]) => renderScopes(value),
        },
        {
            title: '设备范围',
            dataIndex: 'deviceIds',
            width: 320,
            render: (value: string[]) => renderDeviceScope(deviceMap, value),
        },
        { title: 'Webhook 数', dataIndex: 'webhookCount', width: 110 },
        { title: '过期时间', dataIndex: 'expiresAt', width: 180, render: formatDateTime },
        {
            title: '最近使用',
            key: 'lastUsed',
            width: 220,
            render: (_, record) =>
                record.lastUsedAt ? (
                    <div className="leading-5">
                        <div>{formatDateTime(record.lastUsedAt)}</div>
                        <div className="text-xs text-muted">{record.lastUsedIp || '--'}</div>
                    </div>
                ) : (
                    '--'
                ),
        },
        {
            title: '备注',
            dataIndex: 'remark',
            width: 220,
            ellipsis: true,
            render: (value: string | null) => value || '--',
        },
        {
            title: '操作',
            key: 'actions',
            width: 220,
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
                    {canEdit && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() =>
                                dialog.confirm({
                                    title: `确认轮换「${record.name}」的认证 Key 吗？`,
                                    content: '旧 Key 会立即失效，第三方系统需要同步更新新 Key。',
                                    okText: '确认轮换',
                                    onOk: () => onRotate(record.id),
                                })
                            }
                        >
                            <RefreshCw size="1em" />
                            轮换
                        </Button>
                    )}
                    {canDelete && (
                        <Button
                            variant="danger-soft"
                            onPress={() =>
                                dialog.confirm({
                                    title: `确认删除「${record.name}」吗？`,
                                    content:
                                        '删除后主动调用、关联 Webhook 和 MQTT 推送都会失效，此操作不可撤销。',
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
        <div className="mb-4 space-y-4">
            <Notice
                type="info"
                showIcon
                title="调用配置说明"
                description="支持创建多个 AccessKey；每个调用配置可单独设置设备范围与访问权限，Webhook 和 MQTT 推送再绑定到对应配置。"
            />
            <DataTable<Access.KeyItem>
                rowKey="id"
                columns={accessKeyColumns}
                dataSource={accessKeys}
                loading={loading}
                pagination={false}
                scroll={{ x: 1760 }}
                locale={{
                    emptyText: canAdd ? '暂无调用配置，请点击右上角“新建调用配置”' : '暂无调用配置',
                }}
            />
        </div>
    );
}
