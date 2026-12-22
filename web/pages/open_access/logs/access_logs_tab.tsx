import { Button } from '@heroui/react/button';
import { useMemo, useState } from 'react';
import { CopyText } from '@/components/ui/copy_text';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Notice } from '@/components/ui/feedback';
import { Popover, Tooltip } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import { eventMeta } from '../delivery/events';
import { deviceSearchText, renderDeviceIdentity } from '../keys/device_scope';
import type { Access } from '../open_access.types';
import { AccessLogDetailDrawer } from './access_log_detail_drawer';
import {
    actionLabel,
    formatPayload,
    LOG_ACTION_OPTIONS,
    LOG_DIRECTION_OPTIONS,
    LOG_STATUS_OPTIONS,
} from './log_display';
import type { useAccessLogs } from './use_access_logs';

export function AccessLogsTab({
    state,
    accessKeys,
    fixedActions,
    deviceMap,
}: {
    state: ReturnType<typeof useAccessLogs>;
    accessKeys: Access.KeyItem[];
    fixedActions: boolean;
    deviceMap: ReadonlyMap<string, Access.DeviceOption>;
}) {
    const {
        query: { data: logPage, isLoading: loading },
        logQuery,
        keyword: logKeyword,
        updateLogQuery: onUpdateQuery,
        handleLogTableChange: onTableChange,
        reset: onReset,
    } = state;
    const [selectedLog, setSelectedLog] = useState<Access.LogItem | null>(null);
    const [logDetailOpen, setLogDetailOpen] = useState(false);
    function onSelectLog(log: Access.LogItem) {
        setSelectedLog(log);
        setLogDetailOpen(true);
    }
    const logs = useMemo(() => {
        const accessLogs = logPage?.list ?? [];
        const keyword = logKeyword.trim().toLowerCase();
        if (!keyword) return accessLogs;
        return accessLogs.filter((item) =>
            [
                item.accessKeyName ?? '',
                item.webhookName ?? '',
                item.action,
                item.eventType ?? '',
                item.target ?? '',
                item.deviceCode ?? '',
                item.message ?? '',
                item.deviceId ? deviceSearchText(deviceMap, item.deviceId) : '',
            ]
                .join(' ')
                .toLowerCase()
                .includes(keyword)
        );
    }, [logPage, logKeyword, deviceMap]);
    const renderLogPayload = (title: string, payload: Record<string, unknown>) => {
        const content = formatPayload(payload);
        if (!content) return null;
        return (
            <Popover
                trigger="click"
                title={title}
                content={
                    <CopyText
                        text={content}
                        label="复制内容"
                        className="!mb-0 max-h-[360px] max-w-[520px] overflow-auto whitespace-pre-wrap rounded-lg bg-console p-3 font-mono text-xs !text-inverse"
                    >
                        {content}
                    </CopyText>
                }
            >
                <Button size="sm" variant="ghost" className="text-accent !px-0">
                    {title}
                </Button>
            </Popover>
        );
    };
    const logColumns: ColumnsType<Access.LogItem> = [
        { title: '时间', dataIndex: 'createdAt', width: 180, render: formatDateTime },
        {
            title: '调用配置',
            key: 'accessKey',
            width: 220,
            render: (_, record) => (
                <div className="leading-5">
                    <div>{record.accessKeyName ?? '--'}</div>
                    <div className="text-xs text-muted">
                        {record.mqttName
                            ? `MQTT：${record.mqttName}`
                            : record.webhookName
                              ? `Webhook：${record.webhookName}`
                              : '--'}
                    </div>
                </div>
            ),
        },
        {
            title: '来源',
            dataIndex: 'direction',
            width: 120,
            render: (value: 'pull' | 'push') => (
                <StatusChip color={value === 'pull' ? 'blue' : 'purple'}>
                    {value === 'pull' ? '主动调用' : '事件推送'}
                </StatusChip>
            ),
        },
        {
            title: '动作 / 事件',
            key: 'action',
            width: 220,
            render: (_, record) => {
                const meta = eventMeta(record.eventType);
                return (
                    <div className="leading-5">
                        <div>{actionLabel(record.action)}</div>
                        <div className="text-xs text-muted">
                            {record.eventType ? (
                                <StatusChip color={meta?.color ?? 'default'} className="!mr-0">
                                    {meta?.label ?? record.eventType}
                                </StatusChip>
                            ) : (
                                '--'
                            )}
                        </div>
                    </div>
                );
            },
        },
        {
            title: '设备',
            key: 'device',
            width: 260,
            render: (_, record) =>
                record.deviceId || record.deviceCode ? (
                    <div className="leading-5">
                        {record.deviceId ? (
                            renderDeviceIdentity(deviceMap, record.deviceId, record.deviceCode)
                        ) : (
                            <div>{record.deviceCode}</div>
                        )}
                    </div>
                ) : (
                    '--'
                ),
        },
        {
            title: '目标',
            key: 'target',
            width: 260,
            render: (_, record) => (
                <Tooltip title={record.target ?? '--'}>
                    <div className="leading-5">
                        <div className="truncate">{record.target ?? '--'}</div>
                        <div className="text-xs text-muted">
                            {record.httpMethod?.toUpperCase() || '--'}
                        </div>
                    </div>
                </Tooltip>
            ),
        },
        {
            title: '结果',
            key: 'status',
            width: 130,
            render: (_, record) => (
                <div className="leading-5">
                    <StatusChip
                        color={record.status === 'success' ? 'success' : 'error'}
                        className="!mr-0"
                    >
                        {record.status === 'success' ? '成功' : '失败'}
                    </StatusChip>
                    <div className="text-xs text-muted">
                        {record.action === 'mqtt'
                            ? 'MQTT / QoS 1'
                            : `HTTP ${record.httpStatus ?? '--'}`}
                    </div>
                </div>
            ),
        },
        {
            title: '摘要',
            dataIndex: 'message',
            width: 220,
            render: (value: string | null) => value || '--',
        },
        {
            title: '载荷',
            key: 'payload',
            width: 150,
            render: (_, record) => {
                const request = renderLogPayload('请求体', record.requestPayload);
                const response = renderLogPayload('响应体', record.responsePayload);
                return request || response ? (
                    <div className="inline-flex flex-wrap items-center gap-2">
                        {request}
                        {response}
                    </div>
                ) : (
                    '--'
                );
            },
        },
        {
            title: '操作',
            key: 'actions',
            width: 90,
            fixed: fixedActions ? 'right' : undefined,
            render: (_, record) => (
                <Button className="text-accent" variant="ghost" onPress={() => onSelectLog(record)}>
                    详情
                </Button>
            ),
        },
    ];
    return (
        <div className="space-y-4">
            <Notice
                type="info"
                showIcon
                title="记录说明"
                description="主动调用记录第三方查询与控制请求；Webhook 和 MQTT 推送记录平台投递事件的结果。"
            />
            <div className="flex flex-wrap gap-3">
                <Select
                    allowClear
                    value={logQuery.accessKeyId}
                    placeholder="筛选调用配置"
                    className="min-w-[180px]"
                    options={accessKeys.map((item) => ({ label: item.name, value: item.id }))}
                    onChange={(accessKeyId) => onUpdateQuery({ accessKeyId })}
                />
                <Select
                    allowClear
                    value={logQuery.direction}
                    placeholder="筛选来源"
                    className="min-w-[160px]"
                    options={LOG_DIRECTION_OPTIONS}
                    onChange={(direction) => onUpdateQuery({ direction })}
                />
                <Select
                    allowClear
                    value={logQuery.action}
                    placeholder="筛选动作"
                    className="min-w-[160px]"
                    options={LOG_ACTION_OPTIONS}
                    onChange={(action) => onUpdateQuery({ action })}
                />
                <Select
                    allowClear
                    value={logQuery.status}
                    placeholder="筛选结果"
                    className="min-w-[160px]"
                    options={LOG_STATUS_OPTIONS}
                    onChange={(status) => onUpdateQuery({ status })}
                />
                <Button variant="outline" onPress={onReset}>
                    重置筛选
                </Button>
            </div>
            <DataTable<Access.LogItem>
                rowKey="id"
                columns={logColumns}
                dataSource={logs}
                loading={loading}
                onChange={onTableChange}
                pagination={{
                    current: logPage?.page ?? Number(logQuery.page ?? 1),
                    pageSize: logPage?.pageSize ?? Number(logQuery.pageSize ?? 20),
                    total: logPage?.total ?? 0,
                    showSizeChanger: true,
                    showTotal: (total) => `共 ${total} 条`,
                }}
                scroll={{ x: 1960 }}
            />
            <AccessLogDetailDrawer
                open={logDetailOpen}
                selectedLog={selectedLog}
                deviceMap={deviceMap}
                onClose={() => setLogDetailOpen(false)}
                afterClose={() => setSelectedLog(null)}
            />
        </div>
    );
}
