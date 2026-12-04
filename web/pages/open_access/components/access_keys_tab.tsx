import { ReloadOutlined } from '@ant-design/icons';
import { Alert, App, Button, Card, Space, Table, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { StatusTag } from '@/components/status_tag';
import { formatDateTime } from '@/utils/date_time';
import type { Access } from '../open_access.types';
import { renderDeviceScope, renderScopes } from './access_modals';

export function AccessKeysSection({
    accessKeys,
    webhooksTotal,
    webhooksCount,
    logTotal,
    coveredDeviceCount,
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
    webhooksTotal: number;
    webhooksCount: number;
    logTotal: number;
    coveredDeviceCount: number;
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
    const { modal } = App.useApp();
    const accessKeyEnabledCount = accessKeys.filter((item) => item.status === 'enabled').length;
    const accessKeyColumns: ColumnsType<Access.KeyItem> = [
        { title: '名称', dataIndex: 'name', width: 180 },
        {
            title: '认证 Key 前缀',
            dataIndex: 'accessKeyPrefix',
            width: 180,
            render: (value: string) => (
                <Typography.Text code className="font-mono text-xs">
                    {value}
                </Typography.Text>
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
                        <div className="text-xs text-slate-500">{record.lastUsedIp || '--'}</div>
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
                <Space wrap>
                    {canEdit && (
                        <Button
                            type="link"
                            onClick={() => {
                                onEdit(record);
                            }}
                        >
                            编辑
                        </Button>
                    )}
                    {canEdit && (
                        <Button
                            type="link"
                            icon={<ReloadOutlined />}
                            onClick={() =>
                                modal.confirm({
                                    title: `确认轮换「${record.name}」的认证 Key 吗？`,
                                    content: '旧 Key 会立即失效，第三方系统需要同步更新新 Key。',
                                    okText: '确认轮换',
                                    onOk: () => onRotate(record.id),
                                })
                            }
                        >
                            轮换
                        </Button>
                    )}
                    {canDelete && (
                        <Button
                            type="link"
                            danger
                            onClick={() =>
                                modal.confirm({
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
                </Space>
            ),
        },
    ];
    return (
        <>
            <div className="mb-4 grid gap-4 md:grid-cols-2 xl:grid-cols-4">
                <Card size="small" className="border-slate-200">
                    <div className="text-xs uppercase tracking-[0.2em] text-slate-400">
                        调用配置
                    </div>
                    <div className="mt-2 text-3xl font-semibold text-slate-900">
                        {accessKeys.length}
                    </div>
                    <div className="mt-2 text-sm text-slate-500">
                        启用 {accessKeyEnabledCount} / 总数 {accessKeys.length}
                    </div>
                </Card>
                <Card size="small" className="border-slate-200">
                    <div className="text-xs uppercase tracking-[0.2em] text-slate-400">Webhook</div>
                    <div className="mt-2 text-3xl font-semibold text-slate-900">
                        {webhooksTotal}
                    </div>
                    <div className="mt-2 text-sm text-slate-500">
                        启用 {webhooksCount} / 总数 {webhooksTotal}
                    </div>
                </Card>
                <Card size="small" className="border-slate-200">
                    <div className="text-xs uppercase tracking-[0.2em] text-slate-400">
                        设备覆盖
                    </div>
                    <div className="mt-2 text-3xl font-semibold text-slate-900">
                        {coveredDeviceCount}
                    </div>
                    <div className="mt-2 text-sm text-slate-500">
                        当前所有调用配置共覆盖 {coveredDeviceCount} 台设备
                    </div>
                </Card>
                <Card size="small" className="border-slate-200">
                    <div className="text-xs uppercase tracking-[0.2em] text-slate-400">
                        调用记录
                    </div>
                    <div className="mt-2 text-3xl font-semibold text-slate-900">{logTotal}</div>
                    <div className="mt-2 text-sm text-slate-500">
                        包含主动调用、Webhook 与 MQTT 推送结果
                    </div>
                </Card>
            </div>
            <div className="mb-4 space-y-4">
                <Alert
                    type="info"
                    showIcon
                    title="调用配置说明"
                    description="支持创建多个 AccessKey；每个调用配置可单独设置设备范围与访问权限，Webhook 和 MQTT 推送再绑定到对应配置。"
                />
                <Table<Access.KeyItem>
                    rowKey="id"
                    columns={accessKeyColumns}
                    dataSource={accessKeys}
                    loading={loading}
                    pagination={false}
                    scroll={{ x: 1760 }}
                    locale={{
                        emptyText: canAdd
                            ? '暂无调用配置，请点击右上角“新建调用配置”'
                            : '暂无调用配置',
                    }}
                />
            </div>
        </>
    );
}
