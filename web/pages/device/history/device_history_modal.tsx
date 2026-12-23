import { CopyOutlined } from '@ant-design/icons';
import {
    App,
    Button,
    DatePicker,
    Empty,
    Flex,
    Grid,
    Modal,
    Pagination,
    Popover,
    Segmented,
    Table,
    Tooltip,
    Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { Dayjs } from 'dayjs';
import dayjs from 'dayjs';
import { useMemo, useState } from 'react';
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
    const { message } = App.useApp();
    if (!payloads.length) return <Typography.Text type="secondary">—</Typography.Text>;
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
                type="text"
                size="small"
                icon={<CopyOutlined />}
                aria-label="复制原始报文"
                onClick={async () => {
                    try {
                        await navigator.clipboard.writeText(text);
                        message.success('原始报文已复制');
                    } catch {
                        message.error('复制失败，请在悬浮内容中手动复制');
                    }
                }}
            />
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
    const [modalReady, setModalReady] = useState(false);
    const [chartTotal, setChartTotal] = useState<number>();
    // 窄屏用简洁分页，保证分页条单行，不把表格挤出弹窗。
    const compactPagination = !(Grid.useBreakpoint().sm ?? true);
    const [pagination, setPagination] = useState<
        Omit<Device.HistoryRecordQuery, keyof Device.HistoryRange>
    >({
        page: 1,
        pageSize: 20,
    });
    const resetPage = () => setPagination({ page: 1, pageSize: pagination.pageSize });
    const [range, setRange] = useState<[Dayjs, Dayjs]>(createDefaultHistoryRange);
    const historyRange = useMemo<Device.HistoryRange>(
        () => ({ startTime: range[0].toISOString(), endTime: range[1].toISOString() }),
        [range]
    );
    const query = useMemo<Device.HistoryRecordQuery>(
        () => ({ ...pagination, ...historyRange }),
        [pagination, historyRange]
    );
    const { data, isLoading, isFetching, isError, refetch } = useDeviceHistory(
        device.id,
        query,
        mode === 'table'
    );
    // 表体高度取自表格所在弹性区域：工具栏在窄屏换行时表格随之收缩，弹窗内只有表体一个滚动区域。
    const { containerRef: tableAreaRef, scrollY: tableBodyHeight } = useTableScrollY({
        minHeight: HISTORY_TABLE_MIN_BODY_HEIGHT,
        enabled: modalReady && mode === 'table',
    });
    const records = data?.list ?? EMPTY_HISTORY_RECORDS;
    const retryPage = () => {
        if (pagination.cursorId) {
            setPagination({ page: pagination.page, pageSize: pagination.pageSize });
        } else {
            void refetch();
        }
    };
    const changePage = (page: number, pageSize: number) => {
        const last = records.at(-1);
        if (last && page === pagination.page + 1 && pageSize === pagination.pageSize) {
            // 保留服务端的微秒精度；跳页、回退及换页大小不复用游标。
            setPagination({ page, pageSize, cursorReportTime: last.reportTime, cursorId: last.id });
        } else {
            setPagination({ page, pageSize });
        }
    };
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
        <Modal
            open
            centered
            onCancel={onClose}
            afterOpenChange={setModalReady}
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
                <Flex
                    justify="space-between"
                    align="center"
                    gap={12}
                    wrap
                    className="mb-3 shrink-0"
                >
                    <Flex align="center" gap={12} wrap className="min-w-0">
                        <Segmented<HistoryViewMode>
                            options={HISTORY_VIEW_OPTIONS}
                            value={mode}
                            onChange={setMode}
                        />
                        <DatePicker.RangePicker
                            className="max-w-full"
                            showTime
                            allowClear={false}
                            value={range}
                            presets={getHistoryTimePresets()}
                            onChange={(value) => {
                                if (!value?.[0] || !value[1]) return;
                                setRange([value[0], value[1]]);
                                resetPage();
                            }}
                        />
                    </Flex>
                    <Flex align="center" gap={12}>
                        {mode === 'chart' && chartTotal !== undefined && (
                            <Typography.Text type="secondary">共 {chartTotal} 条</Typography.Text>
                        )}
                        <Button
                            onClick={() => {
                                setRange(createDefaultHistoryRange());
                                resetPage();
                            }}
                        >
                            重置
                        </Button>
                    </Flex>
                </Flex>
                {mode === 'chart' ? (
                    <DeviceHistoryChart
                        device={device}
                        range={historyRange}
                        onTotalChange={setChartTotal}
                    />
                ) : (
                    <>
                        <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                            <Table
                                rowKey="id"
                                size="small"
                                pagination={false}
                                columns={columns}
                                dataSource={records}
                                loading={isLoading || isFetching}
                                scroll={{ x: tableWidth, y: tableBodyHeight }}
                                locale={{
                                    emptyText: isError ? (
                                        <Empty description="历史数据加载失败">
                                            <Button onClick={retryPage}>按页码重试</Button>
                                        </Empty>
                                    ) : (
                                        <Empty description="当前时间范围暂无历史数据" />
                                    ),
                                }}
                            />
                        </div>
                        <Flex justify="flex-end" className="mt-3 shrink-0">
                            <Pagination
                                current={pagination.page}
                                pageSize={pagination.pageSize}
                                total={data?.total ?? 0}
                                simple={compactPagination}
                                showSizeChanger={!compactPagination}
                                showTotal={(total) => `共 ${total} 条`}
                                onChange={changePage}
                            />
                        </Flex>
                    </>
                )}
            </div>
        </Modal>
    );
};
