import type { Device } from '../device.types';
import {
    getRawHistoryPointName,
    HISTORY_VALUE_TYPES,
    isPlainHistoryPointRecord,
} from './history_points';

type HistorySample = { kind: Device.HistoryChartKind; value: number } | { kind: 'text' } | null;
const DEFAULT_HISTORY_CHART_POINTS = 4;

const readRawHistorySample = (rawPoint: unknown): HistorySample => {
    let value: unknown = rawPoint;
    let valueType: Device.HistoryValueType | undefined;
    if (isPlainHistoryPointRecord(rawPoint)) {
        value = Object.hasOwn(rawPoint, 'value') ? rawPoint.value : rawPoint;
        if (
            typeof rawPoint.value_type === 'string' &&
            Object.hasOwn(HISTORY_VALUE_TYPES, rawPoint.value_type)
        ) {
            valueType = rawPoint.value_type as Device.HistoryValueType;
        }
    }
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

const buildFallbackPointsByName = (
    values: Record<string, unknown>,
    wantedLabels: ReadonlySet<string>
): Map<string, unknown> | null => {
    let byName: Map<string, unknown> | null = null;
    for (const key in values) {
        if (!Object.hasOwn(values, key)) continue;
        const rawPoint = values[key];
        const name = getRawHistoryPointName(rawPoint, key);
        if (!name || !wantedLabels.has(name)) continue;
        if (!byName) byName = new Map<string, unknown>();
        if (!byName.has(name)) byName.set(name, rawPoint);
    }
    return byName;
};

const findRawHistoryPoint = (
    values: Record<string, unknown> | undefined,
    column: Pick<Device.HistoryPointColumn, 'keys' | 'label'>,
    getFallbackByName: () => Map<string, unknown> | null
): unknown => {
    if (!values) return undefined;
    for (let i = 0; i < column.keys.length; ++i) {
        const key = column.keys[i];
        if (Object.hasOwn(values, key)) return values[key];
    }
    return getFallbackByName()?.get(column.label);
};

/**
 * 从表格点位中选出可绘制的点位：全部非空样本均为布尔时画阶梯线，均为数值或布尔时画折线；
 * 出现文本、JSON、媒体样本或没有任何非空样本的点位不绘制。
 */
export const getHistoryChartPoints = (
    records: Device.HistoryRecord[],
    columns: Device.HistoryPointColumn[]
): Device.HistoryChartPoint[] => {
    if (!records.length || !columns.length) return [];
    const kinds = new Array<Device.HistoryChartKind | 'text' | undefined>(columns.length);
    const wantedLabels = new Set(columns.map((column) => column.label));
    let activeCount = columns.length;

    for (let r = 0; r < records.length && activeCount > 0; ++r) {
        const values = records[r].values as Record<string, unknown> | undefined;
        if (!values) continue;
        let fallbackBuilt = false;
        let fallbackByName: Map<string, unknown> | null = null;
        const getFallback = () => {
            if (!fallbackBuilt) {
                fallbackBuilt = true;
                fallbackByName = buildFallbackPointsByName(values, wantedLabels);
            }
            return fallbackByName;
        };
        for (let c = 0; c < columns.length; ++c) {
            const current = kinds[c];
            if (current === 'text') continue;
            const rawPoint = findRawHistoryPoint(values, columns[c], getFallback);
            if (rawPoint === undefined) continue;
            const sample = readRawHistorySample(rawPoint);
            if (!sample) continue;
            if (sample.kind === 'text') {
                kinds[c] = 'text';
                --activeCount;
                continue;
            }
            kinds[c] = current === 'number' || sample.kind === 'number' ? 'number' : 'boolean';
        }
    }

    const result: Device.HistoryChartPoint[] = [];
    for (let c = 0; c < columns.length; ++c) {
        const kind = kinds[c];
        if (kind === 'number' || kind === 'boolean') {
            result.push({ ...columns[c], kind });
        }
    }
    return result;
};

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
    const series: Device.HistoryChartSeries[] = points.map((point) => {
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
        return { point, axisIndex, data: [] };
    });

    if (!records.length || !points.length) {
        return { axes, series };
    }

    const wantedLabels = new Set(points.map((point) => point.label));
    for (let r = 0; r < records.length; ++r) {
        const time = Date.parse(records[r].reportTime);
        if (!Number.isFinite(time)) continue;
        const values = records[r].values as Record<string, unknown> | undefined;
        if (!values) continue;
        let fallbackBuilt = false;
        let fallbackByName: Map<string, unknown> | null = null;
        const getFallback = () => {
            if (!fallbackBuilt) {
                fallbackBuilt = true;
                fallbackByName = buildFallbackPointsByName(values, wantedLabels);
            }
            return fallbackByName;
        };
        for (let p = 0; p < points.length; ++p) {
            const rawPoint = findRawHistoryPoint(values, points[p], getFallback);
            if (rawPoint === undefined) continue;
            const sample = readRawHistorySample(rawPoint);
            series[p].data.push([time, sample && sample.kind !== 'text' ? sample.value : null]);
        }
    }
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
