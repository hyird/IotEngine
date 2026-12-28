import { describe, expect, test } from 'bun:test';
import type { Device } from '../../../web/pages/device/device.types';
import { buildHistoryPointColumns } from '../../../web/pages/device/history/history_points';
import {
    buildHistoryChartSeries,
    getDefaultHistoryChartKeys,
    getHistoryChartPoints,
    getHistoryChartValue,
} from '../../../web/pages/device/history/history_series';

const element = (values: Partial<Device.Element> & Pick<Device.Element, 'id' | 'name'>) =>
    ({ value: null, ...values }) as Device.Element;
const record = (
    reportTime: string,
    values: Record<string, Device.HistoryPointValue>
): Device.HistoryRecord => ({
    id: reportTime,
    protocol: 'Modbus',
    reportTime,
    source: 'collector',
    values,
    rawPayloadHex: [],
});
const number = (value: number | null) => ({
    value,
    value_type: value === null ? ('null' as const) : ('number' as const),
});
const device = {
    elements: [
        element({ id: 'temperature', name: '温度', unit: '℃', decimals: 1 }),
        element({ id: 'humidity', name: '湿度', unit: '%' }),
        element({ id: 'outlet', name: '出水温度', unit: '℃' }),
        element({ id: 'pump', name: '水泵' }),
        element({ id: 'status', name: '状态文本' }),
        element({ id: 'hidden', name: '隐藏点位', unit: '℃', visible: false }),
    ],
};
const records = [
    record('2026-01-01T00:00:00Z', {
        temperature: number(20.5),
        humidity: number(40),
        outlet: number(18),
        // 历史接口把布尔值规范化为 0/1，并保留入库时的 value_type。
        pump: { value: 1, value_type: 'boolean' },
        status: { value: 'RUN', value_type: 'string' },
        hidden: number(99),
    }),
    record('2026-01-01T00:01:00Z', {
        temperature: number(null),
        humidity: number(41),
        pump: { value: 0, value_type: 'boolean' },
        status: { value: 'STOP', value_type: 'string' },
    }),
    record('2026-01-01T00:02:00Z', {
        temperature: number(21),
        humidity: number(42),
        outlet: number(19),
        pump: { value: 1, value_type: 'boolean' },
        status: { value: 'RUN', value_type: 'string' },
    }),
];
const chartPoints = () => getHistoryChartPoints(records, buildHistoryPointColumns(device, records));

describe('device history chart points', () => {
    test('plots numeric and boolean points and skips text and hidden points', () => {
        expect(chartPoints().map((point) => [point.key, point.kind])).toEqual([
            ['temperature', 'number'],
            ['humidity', 'number'],
            ['outlet', 'number'],
            ['pump', 'boolean'],
        ]);
    });

    test('keeps configured names, units and display precision', () => {
        const [temperature] = chartPoints();
        expect(temperature).toMatchObject({ label: '温度', unit: '℃', decimals: 1 });
    });

    test('a point with any text sample or no non-empty sample is not plotted', () => {
        const mixed = [
            record('2026-01-01T00:00:00Z', { level: number(1), empty: number(null) }),
            record('2026-01-01T00:01:00Z', { level: { value: 'N/A', value_type: 'string' } }),
        ];
        expect(getHistoryChartPoints(mixed, buildHistoryPointColumns({}, mixed))).toEqual([]);
    });

    test('boolean samples mixed with numbers are drawn as a numeric line', () => {
        const mixed = [
            record('2026-01-01T00:00:00Z', { level: { value: 1, value_type: 'boolean' } }),
            record('2026-01-01T00:01:00Z', { level: number(3.5) }),
        ];
        expect(
            getHistoryChartPoints(mixed, buildHistoryPointColumns({}, mixed)).map(
                (point) => point.kind
            )
        ).toEqual(['number']);
    });

    test('records without value types fall back to the JSON value type', () => {
        const legacy = [
            record('2026-01-01T00:00:00Z', {
                flow: { value: 2.5 },
                valve: { value: true },
                label: { value: '12' },
            }),
        ];
        expect(
            getHistoryChartPoints(legacy, buildHistoryPointColumns({}, legacy)).map((point) => [
                point.key,
                point.kind,
            ])
        ).toEqual([
            ['flow', 'number'],
            ['valve', 'boolean'],
        ]);
    });

    test('selects the first numeric points by default', () => {
        expect(getDefaultHistoryChartKeys(chartPoints())).toEqual([
            'temperature',
            'humidity',
            'outlet',
        ]);
        const booleans = chartPoints().filter((point) => point.kind === 'boolean');
        expect(getDefaultHistoryChartKeys(booleans)).toEqual(['pump']);
    });
});

describe('device history chart series', () => {
    test('shares one Y axis per unit and a dedicated 0/1 axis for boolean points', () => {
        const { axes, series } = buildHistoryChartSeries(records, chartPoints());
        expect(axes).toEqual([
            { key: 'number:℃', kind: 'number', unit: '℃' },
            { key: 'number:%', kind: 'number', unit: '%' },
            { key: 'boolean', kind: 'boolean', unit: undefined },
        ]);
        expect(series.map((item) => [item.point.key, item.axisIndex])).toEqual([
            ['temperature', 0],
            ['humidity', 1],
            ['outlet', 0],
            ['pump', 2],
        ]);
    });

    test('breaks a line where a reported value is empty and skips records without the point', () => {
        const { series } = buildHistoryChartSeries(records, chartPoints());
        const data = Object.fromEntries(series.map((item) => [item.point.key, item.data]));
        const minute = 60_000;
        const start = Date.parse('2026-01-01T00:00:00Z');
        expect(data.temperature).toEqual([
            [start, 20.5],
            [start + minute, null],
            [start + 2 * minute, 21],
        ]);
        expect(data.outlet).toEqual([
            [start, 18],
            [start + 2 * minute, 19],
        ]);
        expect(data.pump).toEqual([
            [start, 1],
            [start + minute, 0],
            [start + 2 * minute, 1],
        ]);
    });

    test('numeric points without a unit share one unitless axis', () => {
        const unitless = [record('2026-01-01T00:00:00Z', { first: number(1), second: number(2) })];
        const { axes, series } = buildHistoryChartSeries(
            unitless,
            getHistoryChartPoints(unitless, buildHistoryPointColumns({}, unitless))
        );
        expect(axes).toEqual([{ key: 'number:', kind: 'number', unit: undefined }]);
        expect(series.map((item) => item.axisIndex)).toEqual([0, 0]);
    });

    test('tooltip lookup reads every series at the hovered report time', () => {
        const { series } = buildHistoryChartSeries(records, chartPoints());
        const data = Object.fromEntries(series.map((item) => [item.point.key, item.data]));
        const time = Date.parse('2026-01-01T00:01:00Z');
        expect(getHistoryChartValue(data.humidity, time)).toEqual([time, 41]);
        expect(getHistoryChartValue(data.temperature, time)).toEqual([time, null]);
        // The record at this time does not contain the point at all.
        expect(getHistoryChartValue(data.outlet, time)).toBeUndefined();
        expect(getHistoryChartValue([], time)).toBeUndefined();
    });

    test('matches points by label when column keys only carry configured ids and handles 50k sparse multi-stream records', () => {
        const renamed = [
            record('2026-01-01T00:00:00Z', {
                legacy_temp: { name: '温度', unit: '℃', value: 16.2, value_type: 'number' },
            }),
        ];
        const customColumns: Device.HistoryPointColumn[] = [
            { key: 'temp_col', keys: ['missing_id'], label: '温度', order: 0, unit: '℃' },
        ];
        const matchedPoints = getHistoryChartPoints(renamed, customColumns);
        expect(matchedPoints.map((p) => [p.key, p.kind])).toEqual([['temp_col', 'number']]);
        const matchedSeries = buildHistoryChartSeries(renamed, matchedPoints);
        expect(matchedSeries.series[0]?.data).toEqual([[Date.parse('2026-01-01T00:00:00Z'), 16.2]]);

        const sparseDevice = {
            elements: [
                ...Array.from({ length: 8 }, (_, idx) =>
                    element({ id: `m${idx}`, name: `主点位${idx}`, unit: 'kPa' })
                ),
                ...Array.from({ length: 4 }, (_, idx) =>
                    element({ id: `d${idx}`, name: `派生${idx}`, unit: 'm3/h' })
                ),
            ],
        };
        const baseMs = Date.UTC(2026, 0, 1);
        const bulkRecords: Device.HistoryRecord[] = new Array(50_000);
        for (let i = 0; i < 50_000; ++i) {
            const values: Record<string, Device.HistoryPointValue> =
                i % 2 === 0
                    ? {
                          m0: number(i),
                          m1: number(i + 1),
                          m2: number(null),
                          m3: number(10),
                          m4: number(20),
                          m5: number(30),
                          m6: number(40),
                          m7: number(50),
                      }
                    : {
                          d0: number(i * 0.5),
                          d1: number(100),
                          d2: { value: i % 3 === 0 ? 1 : 0, value_type: 'boolean' },
                          d3: { value: 'TEXT', value_type: 'string' },
                      };
            bulkRecords[i] = record(new Date(baseMs + i * 1000).toISOString(), values);
        }
        const cols = buildHistoryPointColumns(sparseDevice, bulkRecords);
        const pts = getHistoryChartPoints(bulkRecords, cols);
        // m2 has only null values and d3 is text, leaving 7 primary + 3 derived plottable points.
        expect(pts.length).toBe(10);
        const built = buildHistoryChartSeries(bulkRecords, pts);
        expect(built.series[0]?.data.length).toBe(25_000);
        expect(built.series[7]?.data.length).toBe(25_000);
    });
});
