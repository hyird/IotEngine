import type { Device } from '../device.types';
import { getHistoryPoint } from './history_points';

type HistorySample = { kind: Device.HistoryChartKind; value: number } | { kind: 'text' } | null;
const DEFAULT_HISTORY_CHART_POINTS = 4;
const readHistorySample = (point: Device.HistoryPointValue): HistorySample => {
    const { value, value_type: valueType } = point;
    if (value === null || value === undefined || value === '' || valueType === 'null') return null;
    if (valueType === 'boolean' || (valueType === undefined && typeof value === 'boolean')) {
        if (typeof value === 'boolean') return { kind: 'boolean', value: value ? 1 : 0 };
        return value === 0 || value === 1 ? { kind: 'boolean', value } : { kind: 'text' };
    }
    if (
        (valueType === 'number' || valueType === undefined) &&
        typeof value === 'number' &&
        Number.isFinite(value)
    )
        return { kind: 'number', value };
    return { kind: 'text' };
};
/**
 * 从表格点位中选出可绘制的点位：全部非空样本均为布尔时画阶梯线，均为数值或布尔时画折线；
 * 出现文本、JSON、媒体样本或没有任何非空样本的点位不绘制。
 */
export const getHistoryChartPoints = (
    records: Device.HistoryRecord[],
    columns: Device.HistoryPointColumn[]
): Device.HistoryChartPoint[] =>
    columns.flatMap((column) => {
        let kind: Device.HistoryChartKind | undefined;
        for (const record of records) {
            const point = getHistoryPoint(record, column);
            const sample = point && readHistorySample(point);
            if (!sample) continue;
            if (sample.kind === 'text') return [];
            kind = kind === 'number' || sample.kind === 'number' ? 'number' : 'boolean';
        }
        return kind ? [{ ...column, kind }] : [];
    });
/** 默认勾选前几个数值点位；没有数值点位时取前几个布尔点位。 */
export const getDefaultHistoryChartKeys = (points: Device.HistoryChartPoint[]) => {
    const numeric = points.filter((point) => point.kind === 'number');
    return (numeric.length ? numeric : points)
        .slice(0, DEFAULT_HISTORY_CHART_POINTS)
        .map((point) => point.key);
};
/**
 * 按上报时间构建曲线序列：同单位数值点位共用一条 Y 轴，布尔点位共用一条 0/1 轴。
 * 记录未包含该点位时不产生样本；包含但值为空时产生 null，使曲线在缺失处断开。
 */
export const buildHistoryChartSeries = (
    records: Device.HistoryRecord[],
    points: Device.HistoryChartPoint[]
): Device.HistoryChart => {
    const axes: Device.HistoryChartAxis[] = [];
    const axisIndexes = new Map<string, number>();
    const times = records.map((record) => Date.parse(record.reportTime));
    const series = points.map((point): Device.HistoryChartSeries => {
        const axisKey = point.kind === 'boolean' ? 'boolean' : `number:${point.unit ?? ''}`;
        let axisIndex = axisIndexes.get(axisKey);
        if (axisIndex === undefined) {
            axisIndex = axes.length;
            axisIndexes.set(axisKey, axisIndex);
            axes.push({
                key: axisKey,
                kind: point.kind,
                unit: point.kind === 'number' ? point.unit || undefined : undefined,
            });
        }
        const data: Device.HistoryChartSeries['data'] = [];
        records.forEach((record, index) => {
            const value = getHistoryPoint(record, point);
            if (!value || !Number.isFinite(times[index])) return;
            const sample = readHistorySample(value);
            data.push([times[index], sample && sample.kind !== 'text' ? sample.value : null]);
        });
        return { point, axisIndex, data };
    });
    return { axes, series };
};
/** 在按上报时间升序的序列中二分查找该时刻的样本；该次上报不含此点位时返回 undefined。 */
export const getHistoryChartValue = (data: Device.HistoryChartSeries['data'], time: number) => {
    let low = 0;
    let high = data.length - 1;
    while (low <= high) {
        const middle = (low + high) >> 1;
        const sampleTime = data[middle][0];
        if (sampleTime === time) return data[middle];
        if (sampleTime < time) low = middle + 1;
        else high = middle - 1;
    }
    return undefined;
};
