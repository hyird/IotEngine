import { App, Button, Grid, Pagination, Result, Select, Skeleton, Space, Table, Tag } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useState } from 'react';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { usePermission } from '@/hooks/use_permission';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import {
    useAlertAcknowledge,
    useAlertBatchAcknowledge,
    useAlertRecordList,
    useAlertStats,
} from './alert.service';
import type { Alert } from './alert.types';
import {
    ConditionEditor,
    type DictItem,
    type ElementOption,
} from './components/alert_condition_editor';
import {
    RuleConfigModal,
    SEVERITY_COLORS,
    SEVERITY_LABELS,
    SEVERITY_OPTIONS,
    STATUS_COLORS,
    STATUS_LABELS,
    STATUS_OPTIONS,
} from './components/rule_config_modal';
import { AlertRuleFormModal } from './components/rule_form_modal';
import { AlertTemplateFormModal } from './components/template_form_modal';

export {
    AlertRuleFormModal,
    AlertTemplateFormModal,
    ConditionEditor,
    type DictItem,
    type ElementOption,
};
const DATE_TIME_COLUMN_WIDTH = 180;

const AlertPage = () => {
    const canQuery = usePermission('iot:alert:query');
    const canAck = usePermission('iot:alert:ack');
    const [severity, setSeverity] = useState('');
    const [status, setStatus] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 20 });
    const [selectedRowKeys, setSelectedRowKeys] = useState<string[]>([]);
    const [configModalOpen, setConfigModalOpen] = useState(false);
    const compactPagination = !(Grid.useBreakpoint().sm ?? true);
    const { containerRef: tableAreaRef, scrollY: tableBodyHeight } = useTableScrollY();
    const { modal } = App.useApp();
    const recordParams = {
        page: pagination.page,
        pageSize: pagination.pageSize,
        severity: severity || undefined,
        status: status || undefined,
    };
    const {
        data: stats,
        isLoading: statsLoading,
        error: statsError,
        connectionError: statsConnectionError,
        refetch: retryStats,
    } = useAlertStats(recordParams, {
        enabled: canQuery,
    });
    const {
        data: recordPage,
        isLoading,
        error: recordsError,
        connectionError: recordsConnectionError,
        refetch: retryRecords,
    } = useAlertRecordList(recordParams, { enabled: canQuery });
    const ackMutation = useAlertAcknowledge();
    const batchAckMutation = useAlertBatchAcknowledge();
    if (!canQuery) {
        return (
            <PageContainer>
                <Result status="403" title="无权限" subTitle="您没有查询告警的权限，请联系管理员" />
            </PageContainer>
        );
    }
    const onAcknowledge = (record: Alert.RecordItem) => {
        modal.confirm({
            title: '确认告警',
            content: `确认告警「${record.message}」？`,
            okText: '确认',
            onOk: () => ackMutation.mutate(record.id),
        });
    };
    const onBatchAcknowledge = () => {
        if (selectedRowKeys.length === 0) return;
        modal.confirm({
            title: '批量确认',
            content: `确认选中的 ${selectedRowKeys.length} 条告警？`,
            okText: '确认',
            onOk: () =>
                batchAckMutation.mutate(selectedRowKeys, {
                    onSuccess: () => setSelectedRowKeys([]),
                }),
        });
    };
    const recordColumns: ColumnsType<Alert.RecordItem> = [
        { title: '设备', dataIndex: 'device_name', ellipsis: true, width: 120 },
        {
            title: '级别',
            dataIndex: 'severity',
            width: 80,
            render: (v: Alert.Severity) => (
                <Tag color={SEVERITY_COLORS[v]}>{SEVERITY_LABELS[v] || v}</Tag>
            ),
        },
        { title: '告警消息', dataIndex: 'message', ellipsis: true },
        {
            title: '触发时间',
            dataIndex: 'triggered_at',
            width: DATE_TIME_COLUMN_WIDTH,
            render: (value: string) => formatDateTime(value),
        },
        {
            title: '状态',
            dataIndex: 'status',
            width: 90,
            render: (v: Alert.RecordStatus) => (
                <Tag color={STATUS_COLORS[v]}>{STATUS_LABELS[v] || v}</Tag>
            ),
        },
        {
            title: '确认时间',
            dataIndex: 'acknowledged_at',
            width: DATE_TIME_COLUMN_WIDTH,
            render: (value?: string) => formatDateTime(value),
        },
        {
            title: '操作',
            key: 'actions',
            width: 80,
            fixed: 'right' as const,
            render: (_, record) =>
                canAck && record.status === 'active' ? (
                    <Button type="link" onClick={() => onAcknowledge(record)}>
                        确认
                    </Button>
                ) : null,
        },
    ];
    return (
        <PageContainer
            header={
                <>
                    <LiveQueryError
                        error={
                            recordsError ??
                            statsError ??
                            recordsConnectionError ??
                            statsConnectionError
                        }
                        retry={
                            recordsError || statsError
                                ? () => Promise.all([retryRecords(), retryStats()])
                                : recordsConnectionError
                                  ? retryRecords
                                  : retryStats
                        }
                    />
                    {/* 概要统计 + 管理入口 */}
                    <div className="flex items-center justify-between flex-wrap gap-2 mb-4">
                        {statsLoading ? (
                            <Skeleton.Input
                                active
                                size="small"
                                style={{ width: 'min(500px, 100%)' }}
                            />
                        ) : (
                            <Space size="middle" wrap>
                                <span className="font-medium">
                                    活跃告警
                                    <span className="text-lg font-semibold ml-1">
                                        {stats?.total ?? 0}
                                    </span>
                                </span>
                                <Tag color="red">严重 {stats?.critical ?? 0}</Tag>
                                <Tag color="orange">警告 {stats?.warning ?? 0}</Tag>
                                <Tag color="blue">信息 {stats?.info ?? 0}</Tag>
                                <Tag color="cyan">已确认 {stats?.acknowledged ?? 0}</Tag>
                                <Tag color="green">今日恢复 {stats?.today_resolved ?? 0}</Tag>
                                <Tag>今日新增 {stats?.today_new ?? 0}</Tag>
                                <Tag>涉及设备 {stats?.affected_devices ?? 0}</Tag>
                            </Space>
                        )}
                        <Button onClick={() => setConfigModalOpen(true)}>规则配置</Button>
                    </div>

                    {/* 记录筛选 + 操作 */}
                    <div className="flex items-center justify-between flex-wrap gap-2">
                        <Space wrap>
                            <Select
                                value={severity}
                                onChange={(v) => {
                                    setSeverity(v);
                                    setPagination((prev) => ({ ...prev, page: 1 }));
                                }}
                                options={SEVERITY_OPTIONS}
                                aria-label="告警级别"
                                className="w-[120px]"
                            />
                            <Select
                                value={status}
                                onChange={(v) => {
                                    setStatus(v);
                                    setPagination((prev) => ({ ...prev, page: 1 }));
                                }}
                                options={STATUS_OPTIONS}
                                aria-label="告警状态"
                                className="w-[120px]"
                            />
                        </Space>
                        <Space>
                            {canAck && selectedRowKeys.length > 0 && (
                                <Button
                                    type="primary"
                                    onClick={onBatchAcknowledge}
                                    loading={batchAckMutation.isPending}
                                >
                                    批量确认 ({selectedRowKeys.length})
                                </Button>
                            )}
                        </Space>
                    </div>
                </>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={recordPage?.total ?? 0}
                        simple={compactPagination}
                        showSizeChanger={!compactPagination}
                        showTotal={compactPagination ? undefined : (total) => `共 ${total} 条`}
                        onChange={(page, pageSize) => setPagination({ page, pageSize })}
                    />
                </div>
            }
        >
            {/* 表头和分页固定，只滚动表体。 */}
            <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                <Table<Alert.RecordItem>
                    rowKey="id"
                    columns={recordColumns}
                    dataSource={recordPage?.list || []}
                    loading={isLoading}
                    rowSelection={
                        canAck
                            ? {
                                  selectedRowKeys,
                                  onChange: (keys) => setSelectedRowKeys(keys as string[]),
                                  getCheckboxProps: (record) => ({
                                      disabled: record.status !== 'active',
                                  }),
                              }
                            : undefined
                    }
                    pagination={false}
                    size="middle"
                    scroll={{ x: 'max-content', y: tableBodyHeight }}
                />
            </div>

            {/* 规则配置弹窗 */}
            <RuleConfigModal open={configModalOpen} onClose={() => setConfigModalOpen(false)} />
        </PageContainer>
    );
};

export default AlertPage;
