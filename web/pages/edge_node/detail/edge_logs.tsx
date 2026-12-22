import { Button } from '@heroui/react/button';
import { RefreshCw } from 'lucide-react';
import { useContext } from 'react';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { EmptyState } from '@/components/ui/feedback';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import type { useEdgeLogs } from './use_edge_logs';

const logColors: Record<string, string> = {
    debug: 'default',
    info: 'processing',
    warn: 'warning',
    error: 'error',
};

function logLevelTag(level: string) {
    return <StatusChip color={logColors[level] ?? 'default'}>{level || '-'}</StatusChip>;
}

const logColumns: ColumnsType<Edge.LogLine> = [
    {
        title: '时间',
        dataIndex: 'time',
        width: 170,
        render: (value) => formatDateTime(value),
    },
    {
        title: '级别',
        dataIndex: 'level',
        width: 90,
        render: logLevelTag,
    },
    { title: '来源', dataIndex: 'source', width: 110, render: (value) => value || '-' },
    { title: '事件', dataIndex: 'message', width: 180, render: (value) => value || '-' },
    { title: '详情', dataIndex: 'detail', render: (value) => value || '-' },
];

export function EdgeLogs({
    detail,
    logs,
    canConfig,
}: {
    detail: Edge.Node;
    logs: ReturnType<typeof useEdgeLogs>;
    canConfig: boolean;
}) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    return !detail.status.online ? (
        <EmptyState description="节点当前离线，无法读取运行事件" />
    ) : !detail.capability.logs ? (
        <EmptyState
            description={`节点代理 ${detail.softwareVersion || '当前版本'} 过旧，请升级至 0.3.70 后查看运行事件`}
        />
    ) : (
        <>
            <div className="flex items-center justify-between gap-3 mb-3">
                <div className="inline-flex items-center gap-2">
                    <Select<Edge.LogSetting>
                        className="w-[140px]"
                        placeholder="日志级别"
                        aria-label="日志级别"
                        title="默认 SILENT；其他级别开启后 5 分钟自动恢复，再次设置重新计时。"
                        value={logs.level}
                        loading={logs.saving}
                        disabled={!canConfig}
                        onSelect={logs.selectLevel}
                        options={[
                            { value: 'silent', label: 'SILENT' },
                            { value: 'debug', label: 'DEBUG' },
                            { value: 'info', label: 'INFO' },
                            { value: 'warn', label: 'WARN' },
                            { value: 'error', label: 'ERROR' },
                        ]}
                    />
                    <Select<Edge.LogLevel>
                        allowClear
                        className="w-[140px]"
                        placeholder="筛选级别"
                        aria-label="筛选级别"
                        value={logs.filter}
                        onChange={logs.setFilter}
                        options={[
                            { value: 'debug', label: 'debug' },
                            { value: 'info', label: 'info' },
                            { value: 'warn', label: 'warn' },
                            { value: 'error', label: 'error' },
                        ]}
                    />
                </div>
                <Button
                    variant="outline"
                    isPending={logs.loading}
                    onPress={() => void logs.refresh()}
                >
                    <RefreshCw size="1em" />
                    刷新
                </Button>
            </div>
            <DataTable
                rowKey={(item, index) => `${item.time}-${item.source}-${index ?? 0}`}
                size="small"
                pagination={false}
                loading={logs.loading}
                columns={logColumns}
                dataSource={logs.lines}
                locale={{ emptyText: '暂无运行事件' }}
                sticky={sticky}
                scroll={{ x: 'max-content' }}
            />
        </>
    );
}
