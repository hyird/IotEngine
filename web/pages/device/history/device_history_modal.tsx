import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import type { Dayjs } from 'dayjs';
import dayjs from 'dayjs';
import { Copy } from 'lucide-react';
import { useMemo, useState } from 'react';
import { Segmented } from '@/components/ui/choice';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { DateTimeRange } from '@/components/ui/date_time';
import { Dialog } from '@/components/ui/dialog';
import { EmptyState } from '@/components/ui/feedback';
import { Pagination } from '@/components/ui/pagination';
import { Popover, Tooltip } from '@/components/ui/popover';
import { useBreakpoint } from '@/hooks/use_breakpoint';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import type { Device } from '../device.types';
import { DeviceHistoryChart } from './device_history_chart';
import { useDeviceHistory } from './history.service';
import {
    buildHistoryPointColumns,
    EMPTY_HISTORY_RECORDS,
    formatHistoryValue,
    getHistoryPoint,
} from './history_points';

const createDefaultHistoryRange = (): [Dayjs, Dayjs] => [dayjs().subtract(24, 'hour'), dayjs()];
const getHistoryTimePresets = () => [
    {
        label: '最近1小时',
        value: [dayjs().subtract(1, 'hour'), dayjs()] as [Dayjs, Dayjs],
    },
    {
        label: '最近6小时',
        value: [dayjs().subtract(6, 'hour'), dayjs()] as [Dayjs, Dayjs],
    },
    {
        label: '最近24小时',
        value: createDefaultHistoryRange(),
    },
    {
        label: '最近3天',
        value: [dayjs().subtract(3, 'day').startOf('day'), dayjs()] as [Dayjs, Dayjs],
    },
    {
        label: '最近7天',
        value: [dayjs().subtract(7, 'day').startOf('day'), dayjs()] as [Dayjs, Dayjs],
    },
];

type HistoryViewMode = 'chart' | 'table';
const HISTORY_VIEW_OPTIONS: Array<{ label: string; value: HistoryViewMode }> = [
    { label: '表格', value: 'table' },
    { label: '曲线', value: 'chart' },
];
const HISTORY_TABLE_MIN_BODY_HEIGHT = 120;

function HistoryRawPayloadButton({ payloads }: { payloads: string[] }) {
    if (!payloads.length) return <span className="text-muted">—</span>;
    const text = JSON.stringify(payloads, null, 2);
    return (
        <Popover
            title={`原始报文（${payloads.length} 条，点击按钮复制全部）`}
            content={
                <pre className="m-0 max-h-[60dvh] max-w-[min(680px,80vw)] overflow-auto whitespace-pre-wrap break-all font-mono text-xs">
                    {text}
                </pre>
            }
        >
            <Button
                isIconOnly
                variant="ghost"
                size="sm"
                aria-label="复制原始报文"
                onPress={async () => {
                    try {
                        await navigator.clipboard.writeText(text);
                        toast.success('原始报文已复制');
                    } catch {
                        toast.danger('复制失败，请在悬浮内容中手动复制');
                    }
                }}
            >
                <Copy size="1em" />
            </Button>
        </Popover>
    );
}

export const DeviceHistoryModal = ({
    device,
    onClose,
}: {
    device: Device.Overview;
    onClose: () => void;
}) => {
    const [mode, setMode] = useState<HistoryViewMode>('table');
    const [chartTotal, setChartTotal] = useState<number>();
    // 窄屏用简洁分页，保证分页条单行，不把表格挤出弹窗。
    const compactPagination = !useBreakpoint('sm');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 20 });
    const [range, setRange] = useState<[Dayjs, Dayjs]>(createDefaultHistoryRange);
    const historyRange = useMemo<Device.HistoryRange>(
        () => ({ startTime: range[0].toISOString(), endTime: range[1].toISOString() }),
        [range]
    );
    const query = useMemo<Device.HistoryRecordQuery>(
        () => ({ ...pagination, ...historyRange }),
        [pagination, historyRange]
    );
    const { data, isLoading, isFetching } = useDeviceHistory(device.id, query, mode === 'table');
    // 表体高度取自表格所在弹性区域：工具栏在窄屏换行时表格随之收缩，弹窗内只有表体一个滚动区域。
    const { containerRef: tableAreaRef, scrollY: tableBodyHeight } = useTableScrollY({
        minHeight: HISTORY_TABLE_MIN_BODY_HEIGHT,
        enabled: mode === 'table',
    });
    const records = data?.list ?? EMPTY_HISTORY_RECORDS;
    const pointColumns = useMemo(
        () => buildHistoryPointColumns(device, records),
        [device, records]
    );
    const columns = useMemo<ColumnsType<Device.HistoryRecord>>(() => {
        const tableColumns: ColumnsType<Device.HistoryRecord> = [
            {
                title: '上报时间',
                dataIndex: 'reportTime',
                key: 'reportTime',
                width: 180,
                fixed: 'left',
                render: (value) => formatDateTime(value),
            },
            ...pointColumns.map((column) => ({
                title: column.label,
                key: column.key,
                width: 150,
                ellipsis: true,
                render: (_: unknown, record: Device.HistoryRecord) => {
                    const point = getHistoryPoint(record, column);
                    const text = formatHistoryValue(point, column);
                    return (
                        <Tooltip title={text}>
                            <span className="block min-w-0 truncate tabular-nums">{text}</span>
                        </Tooltip>
                    );
                },
            })),
            {
                title: '原始报文',
                key: 'rawPayloadHex',
                width: 100,
                render: (_, record) => (
                    <HistoryRawPayloadButton payloads={record.rawPayloadHex ?? []} />
                ),
            },
        ];
        return tableColumns;
    }, [pointColumns]);
    const tableWidth = Math.max(760, 280 + pointColumns.length * 150);
    return (
        <Dialog
            open
            centered
            onCancel={onClose}
            title={`历史数据 - ${device.name || device.device_code}`}
            width="min(1240px, 95vw)"
            footer={null}
            destroyOnHidden
            styles={{
                body: {
                    height: '82vh',
                    display: 'flex',
                    flexDirection: 'column',
                    overflow: 'hidden',
                },
            }}
        >
            <div className="flex h-full min-h-0 flex-col">
                <div className="flex flex-wrap items-center justify-between gap-3 mb-3 shrink-0">
                    <div className="flex flex-wrap items-center gap-3 min-w-0">
                        <Segmented<HistoryViewMode>
                            aria-label="历史记录视图"
                            options={HISTORY_VIEW_OPTIONS}
                            value={mode}
                            onChange={setMode}
                        />
                        <DateTimeRange
                            value={range}
                            presets={getHistoryTimePresets()}
                            onChange={(value) => {
                                if (!value?.[0] || !value[1]) return;
                                setRange([value[0], value[1]]);
                                setPagination((current) => ({ ...current, page: 1 }));
                            }}
                        />
                    </div>
                    <div className="flex items-center gap-3">
                        {mode === 'chart' && chartTotal !== undefined && (
                            <span className="text-muted">共 {chartTotal} 条</span>
                        )}
                        <Button
                            variant="outline"
                            onPress={() => {
                                setRange(createDefaultHistoryRange());
                                setPagination((current) => ({ ...current, page: 1 }));
                            }}
                        >
                            重置
                        </Button>
                    </div>
                </div>
                {mode === 'chart' ? (
                    <DeviceHistoryChart
                        device={device}
                        range={historyRange}
                        onTotalChange={setChartTotal}
                    />
                ) : (
                    <>
                        <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                            <DataTable
                                rowKey="id"
                                size="small"
                                pagination={false}
                                columns={columns}
                                dataSource={records}
                                loading={isLoading || isFetching}
                                scroll={{ x: tableWidth, y: tableBodyHeight }}
                                locale={{
                                    emptyText: (
                                        <EmptyState description="当前时间范围暂无历史数据" />
                                    ),
                                }}
                            />
                        </div>
                        <div className="flex justify-end mt-3 shrink-0">
                            <Pagination
                                current={pagination.page}
                                pageSize={pagination.pageSize}
                                total={data?.total ?? 0}
                                simple={compactPagination}
                                showSizeChanger={!compactPagination}
                                showTotal={(total) => `共 ${total} 条`}
                                onChange={(page, pageSize) => setPagination({ page, pageSize })}
                            />
                        </div>
                    </>
                )}
            </div>
        </Dialog>
    );
};
