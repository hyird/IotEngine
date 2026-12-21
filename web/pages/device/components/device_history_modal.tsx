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
    Result,
    Segmented,
    Spin,
    Table,
    Tooltip,
    Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import type { Dayjs } from 'dayjs';
import dayjs from 'dayjs';
import { format } from 'echarts/core';
import type { ReactNode } from 'react';
import { useEffect, useMemo, useState } from 'react';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import {
    buildHistoryChartSeries,
    buildHistoryPointColumns,
    formatHistoryValue,
    getDefaultHistoryChartKeys,
    getHistoryChartPoints,
    getHistoryChartValue,
    getHistoryPoint,
    useDeviceHistory,
    useDeviceHistoryRange,
} from '../device.service';
import type { Device } from '../device.types';
import {
    TimeSeriesChart,
    type TimeSeriesChartOption,
    type TimeSeriesLegendSelection,
} from './time_series_chart';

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
const HISTORY_CHART_AXIS_OFFSET = 56;
/** 超过该采样总数时关闭动画，保证大批量记录首屏与缩放流畅。 */
const HISTORY_CHART_ANIMATION_LIMIT = 5000;
/** 点位按其在可绘制点位中的位置取色，图例开关时曲线颜色不变。 */
const HISTORY_CHART_COLORS = [
    '#5070dd',
    '#b6d634',
    '#505372',
    '#ff994d',
    '#0ca8df',
    '#ffd10a',
    '#fb628b',
    '#785db0',
    '#3fbe95',
];
const HISTORY_TABLE_MIN_BODY_HEIGHT = 120;
const EMPTY_HISTORY_RECORDS: Device.HistoryRecord[] = [];

const niceAxisStep = (rawSpan: number, targetSegments = 6) => {
    const span = Math.max(rawSpan, 1e-6);
    const rough = span / targetSegments;
    const pow10 = 10 ** Math.floor(Math.log10(rough));
    const fraction = rough / pow10;
    const niceFraction = fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10;
    return niceFraction * pow10;
};

const computeNumericAxisBounds = (
    shown: Device.HistoryChartSeries[],
    axisIndex: number
): { min?: number; max?: number; interval?: number } => {
    let dataMin = Number.POSITIVE_INFINITY;
    let dataMax = Number.NEGATIVE_INFINITY;
    for (const item of shown) {
        if (item.axisIndex !== axisIndex) continue;
        for (const [, value] of item.data) {
            if (value === null || !Number.isFinite(value)) continue;
            if (value < dataMin) dataMin = value;
            if (value > dataMax) dataMax = value;
        }
    }
    if (!Number.isFinite(dataMin) || !Number.isFinite(dataMax)) return {};
    const rawSpan = Math.max(0, dataMax - dataMin);
    const pad = rawSpan > 0 ? 2 * rawSpan : Math.abs(dataMax) * 0.2 || 1;
    const targetMin = dataMin >= 0 ? Math.max(0, dataMin - pad) : dataMin - pad;
    const targetMax = dataMax + pad;
    const step = niceAxisStep(targetMax - targetMin, 6);
    const min = Number((Math.floor(targetMin / step) * step).toPrecision(12));
    const max = Number((Math.ceil(targetMax / step) * step).toPrecision(12));
    return { min, max, interval: step };
};

const buildHistoryChartOption = (
    { axes, series }: Device.HistoryChart,
    colors: Map<string, string>,
    visible: ReadonlySet<string>
): TimeSeriesChartOption => {
    const shown = series.filter(({ point }) => visible.has(point.key));
    const sampleCount = shown.reduce((count, item) => count + item.data.length, 0);
    // 只为有显示中曲线的 Y 轴分配位置，隐藏曲线的坐标轴不占左右两侧的偏移。
    const axisSlots = new Map<number, number>();
    for (const { axisIndex } of shown) {
        if (!axisSlots.has(axisIndex)) axisSlots.set(axisIndex, axisSlots.size);
    }
    return {
        animation: sampleCount <= HISTORY_CHART_ANIMATION_LIMIT,
        grid: {
            left: 8,
            right: 8,
            top: 44,
            bottom: 36,
            outerBoundsMode: 'same',
            outerBoundsContain: 'all',
        },
        legend: {
            type: 'scroll',
            top: 0,
            left: 0,
            right: 110,
            selected: Object.fromEntries(
                series.map(({ point }) => [point.label, visible.has(point.key)])
            ),
        },
        toolbox: {
            top: -2,
            right: 0,
            feature: {
                dataZoom: { yAxisIndex: 'none' },
                restore: {},
                saveAsImage: {},
            },
        },
        tooltip: {
            trigger: 'axis',
            confine: true,
            // 降采样后各曲线保留的时刻不同，ECharts 只列出与指针最近时刻重合的曲线；
            // 这里按指针所在上报时间从完整序列中取全部显示中点位的值。
            formatter: (params) => {
                const [first] = Array.isArray(params) ? params : [params];
                const axisValue =
                    first && typeof first === 'object' && 'axisValue' in first
                        ? first.axisValue
                        : undefined;
                const time = Number(axisValue);
                const rows = shown.map(({ point, data }) => {
                    const sample = getHistoryChartValue(data, time);
                    const text = sample ? formatHistoryValue({ value: sample[1] }, point) : '-';
                    return `${format.getTooltipMarker(colors.get(point.key) ?? '')}${format.encodeHTML(point.label)}：${format.encodeHTML(text)}`;
                });
                return [format.encodeHTML(formatDateTime(time)), ...rows].join('<br/>');
            },
        },
        xAxis: { type: 'time', axisLabel: { hideOverlap: true } },
        yAxis: axes.map((axis, index) => {
            const slot = axisSlots.get(index);
            const bounds =
                axis.kind === 'boolean'
                    ? { min: 0, max: 1, interval: 1 }
                    : computeNumericAxisBounds(shown, index);
            return {
                type: 'value',
                show: slot !== undefined,
                scale: axis.kind === 'number',
                name: axis.kind === 'boolean' ? '开关量' : (axis.unit ?? '数值'),
                position: (slot ?? 0) % 2 ? 'right' : 'left',
                offset: Math.floor((slot ?? 0) / 2) * HISTORY_CHART_AXIS_OFFSET,
                axisLine: { show: true },
                splitLine: { show: slot === 0 },
                ...bounds,
            };
        }),
        dataZoom: [
            { type: 'inside', xAxisIndex: 0, filterMode: 'none' },
            { type: 'slider', xAxisIndex: 0, filterMode: 'none', height: 20, bottom: 8 },
        ],
        series: series.map(({ point, axisIndex, data }) => ({
            id: point.key,
            type: 'line',
            name: point.label,
            color: colors.get(point.key),
            yAxisIndex: axisIndex,
            data,
            showSymbol: false,
            connectNulls: false,
            lineStyle: { width: 1.5 },
            ...(point.kind === 'boolean'
                ? { step: 'end' as const }
                : { smooth: true, smoothMonotone: 'x' as const, sampling: 'lttb' as const }),
        })),
    };
};

const DeviceHistoryChart = ({
    device,
    range,
    onTotalChange,
}: {
    device: Device.Overview;
    range: Device.HistoryRange;
    onTotalChange?: (total: number | undefined) => void;
}) => {
    const { data, error, isFetching } = useDeviceHistoryRange(device.id, range);
    useEffect(() => {
        onTotalChange?.(data?.total);
    }, [data?.total, onTotalChange]);
    const records = data?.list ?? EMPTY_HISTORY_RECORDS;
    const points = useMemo(
        () => getHistoryChartPoints(records, buildHistoryPointColumns(device, records)),
        [device, records]
    );
    // 图例开关的选中状态（键为点位名称）；未操作过时按默认点位显示，切换时间范围后保留用户的开关。
    const [legendSelection, setLegendSelection] = useState<TimeSeriesLegendSelection | null>(null);
    const visibleKeys = useMemo(() => {
        const defaults = new Set(getDefaultHistoryChartKeys(points));
        return new Set(
            points
                .filter((point) => legendSelection?.[point.label] ?? defaults.has(point.key))
                .map((point) => point.key)
        );
    }, [points, legendSelection]);
    const option = useMemo(() => {
        const colors = new Map(
            points.map((point, index) => [
                point.key,
                HISTORY_CHART_COLORS[index % HISTORY_CHART_COLORS.length],
            ])
        );
        return buildHistoryChartOption(
            buildHistoryChartSeries(records, points),
            colors,
            visibleKeys
        );
    }, [records, points, visibleKeys]);
    let content: ReactNode;
    if (error) {
        content = <Result status="warning" title="无法加载曲线" subTitle={error.message} />;
    } else if (!data) {
        content = null;
    } else if (!records.length) {
        content = <Empty description="当前时间范围暂无历史数据" />;
    } else if (!points.length) {
        content = <Empty description="当前时间范围没有可绘制的数值或开关量点位" />;
    } else {
        content = (
            <TimeSeriesChart
                key={`${range.startTime}/${range.endTime}`}
                option={option}
                onLegendSelectChanged={setLegendSelection}
                className="h-full w-full"
            />
        );
    }
    return (
        <div className="flex min-h-0 flex-1 flex-col">
            <Spin
                spinning={isFetching}
                wrapperClassName="min-h-0 flex-1 [&>.ant-spin-container]:h-full"
            >
                <div className="flex h-full min-h-[320px] items-center justify-center">
                    {content}
                </div>
            </Spin>
        </div>
    );
};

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
    const [chartTotal, setChartTotal] = useState<number>();
    // 窄屏用简洁分页，保证分页条单行，不把表格挤出弹窗。
    const compactPagination = !(Grid.useBreakpoint().sm ?? true);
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
        <Modal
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
                                setPagination((current) => ({ ...current, page: 1 }));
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
                                setPagination((current) => ({ ...current, page: 1 }));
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
                                    emptyText: <Empty description="当前时间范围暂无历史数据" />,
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
                                onChange={(page, pageSize) => setPagination({ page, pageSize })}
                            />
                        </Flex>
                    </>
                )}
            </div>
        </Modal>
    );
};
