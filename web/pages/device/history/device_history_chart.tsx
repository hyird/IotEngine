import { Empty, Result, Spin } from 'antd';
import { format } from 'echarts/core';
import type { ReactNode } from 'react';
import { useEffect, useMemo, useState } from 'react';
import { formatDateTime } from '@/utils/date_time';
import type { Device } from '../device.types';
import { useDeviceHistoryRange } from './history.service';
import {
    buildHistoryPointColumns,
    EMPTY_HISTORY_RECORDS,
    formatHistoryValue,
} from './history_points';
import {
    buildHistoryChartSeries,
    getDefaultHistoryChartKeys,
    getHistoryChartPoints,
    getHistoryChartValue,
} from './history_series';
import {
    TimeSeriesChart,
    type TimeSeriesChartOption,
    type TimeSeriesLegendSelection,
} from './time_series_chart';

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

export const DeviceHistoryChart = ({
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
    const chart = useMemo(() => buildHistoryChartSeries(records, points), [records, points]);
    const colors = useMemo(
        () =>
            new Map(
                points.map((point, index) => [
                    point.key,
                    HISTORY_CHART_COLORS[index % HISTORY_CHART_COLORS.length],
                ])
            ),
        [points]
    );
    const option = useMemo(
        () => buildHistoryChartOption(chart, colors, visibleKeys),
        [chart, colors, visibleKeys]
    );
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
