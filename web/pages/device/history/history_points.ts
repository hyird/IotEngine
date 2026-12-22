import type { Device } from '../device.types';

export const EMPTY_HISTORY_RECORDS: Device.HistoryRecord[] = [];

const HISTORY_VALUE_TYPES: Record<Device.HistoryValueType, true> = {
    number: true,
    boolean: true,
    string: true,
    null: true,
    json: true,
    media: true,
};
const isPlainRecord = (value: unknown): value is Record<string, unknown> =>
    typeof value === 'object' && value !== null && !Array.isArray(value);
const normalizeHistoryPoint = (point: unknown, fallbackName?: string): Device.HistoryPointValue => {
    if (!isPlainRecord(point)) return { name: fallbackName, value: point };
    return {
        name: typeof point.name === 'string' && point.name.trim() ? point.name : fallbackName,
        value: Object.hasOwn(point, 'value') ? point.value : point,
        unit: typeof point.unit === 'string' ? point.unit : undefined,
        value_type:
            typeof point.value_type === 'string' &&
            Object.hasOwn(HISTORY_VALUE_TYPES, point.value_type)
                ? (point.value_type as Device.HistoryValueType)
                : undefined,
    };
};
const parseBitmaskBigInt = (value: unknown): bigint | null => {
    if (typeof value === 'bigint') return value;
    if (typeof value === 'number') {
        return Number.isFinite(value) ? BigInt(Math.trunc(value)) : null;
    }
    const textValue = typeof value === 'string' ? value.trim() : '';
    if (!textValue) return null;
    if (/^[+-]?0[xX][0-9A-Fa-f]+$/.test(textValue)) {
        try {
            return BigInt(textValue);
        } catch {
            return null;
        }
    }
    if (/^[+-]?\d+$/.test(textValue)) {
        try {
            return BigInt(textValue);
        } catch {
            return null;
        }
    }
    const parsed = Number.parseInt(textValue, /[A-Fa-f]/.test(textValue) ? 16 : 10);
    return Number.isFinite(parsed) ? BigInt(parsed) : null;
};
const parseHistoryBitLabels = (
    value: unknown,
    dictConfig: NonNullable<Device.Element['dictConfig']>
) => {
    const bitmask = parseBitmaskBigInt(value);
    if (bitmask === null) return [];
    return dictConfig.items
        .filter((item) => {
            const bitIndex = Number.parseInt(item.key, 10);
            if (!Number.isInteger(bitIndex) || bitIndex < 0 || bitIndex > 62) return false;
            const bitValue = Number((bitmask >> BigInt(bitIndex)) & 1n);
            const triggerValue = item.value || '1';
            return (
                (triggerValue === '1' && bitValue === 1) || (triggerValue === '0' && bitValue === 0)
            );
        })
        .map((item) => item.label)
        .filter(Boolean);
};
export const formatHistoryValue = (
    point: Device.HistoryPointValue | undefined,
    meta?: Pick<Device.Element, 'decimals' | 'scale' | 'dictConfig' | 'unit'>
) => {
    if (!point) return '-';
    const value = point.value;
    if (value === null || value === undefined || value === '') return '-';
    if (meta?.dictConfig?.mapType === 'VALUE') {
        const mapped = meta.dictConfig.items.find((item) => item.key === String(value))?.label;
        if (mapped) return mapped;
    }
    if (meta?.dictConfig?.mapType === 'BIT') {
        const labels = parseHistoryBitLabels(value, meta.dictConfig);
        if (labels.length) return labels.join('、');
    }
    const numeric = typeof value === 'number' ? value : Number(value);
    let formatted =
        Number.isFinite(numeric) && meta?.decimals !== undefined && meta.decimals >= 0
            ? numeric.toFixed(meta.decimals)
            : typeof value === 'object'
              ? JSON.stringify(value)
              : String(value);
    if (
        typeof value === 'number' &&
        Number.isFinite(value) &&
        (meta?.decimals === undefined || meta.decimals < 0) &&
        meta?.scale !== undefined &&
        Number.isFinite(meta.scale) &&
        meta.scale !== 0
    ) {
        const [coefficient, exponent = '0'] = Math.abs(meta.scale).toString().split('e');
        const decimals = Math.max(0, (coefficient.split('.')[1]?.length ?? 0) - Number(exponent));
        if (decimals <= 15) {
            const rounded = Number(value.toFixed(decimals));
            const tolerance = Number.EPSILON * Math.abs(value);
            if (Math.abs(value - rounded) <= tolerance) formatted = String(rounded);
        }
    }
    const unit = point.unit ?? meta?.unit;
    return unit ? `${formatted} ${unit}` : formatted;
};
export const buildHistoryPointColumns = (
    device: Pick<Device.Overview, 'elements'>,
    records: Device.HistoryRecord[]
): Device.HistoryPointColumn[] => {
    const hidden = new Set<string>();
    const configuredByKey = new Map<string, Device.HistoryPointColumn>();
    const configuredByName = new Map<string, Device.HistoryPointColumn>();
    device.elements?.forEach((element, index) => {
        if (element.visible === false) {
            if (element.id !== undefined) hidden.add(element.id);
            return;
        }
        const label = element.name?.trim();
        const key = element.id?.trim() || label || `configured_${index}`;
        const meta: Device.HistoryPointColumn = {
            key,
            keys: [key],
            label: label || key,
            order: index,
            unit: element.unit,
            decimals: element.decimals,
            scale: element.scale,
            dictConfig: element.dictConfig,
        };
        configuredByKey.set(key, meta);
        if (label) configuredByName.set(label, meta);
    });
    const columns = new Map<string, Device.HistoryPointColumn>();
    let fallbackOrder = device.elements?.length ?? 0;
    for (const record of records) {
        for (const [pointKey, rawPoint] of Object.entries(record.values ?? {})) {
            if (hidden.has(pointKey)) continue;
            const point = normalizeHistoryPoint(rawPoint, pointKey);
            const label = point.name?.trim();
            const configured =
                configuredByKey.get(pointKey) || (label ? configuredByName.get(label) : undefined);
            const key = configured?.key ?? pointKey;
            const existing = columns.get(key);
            if (existing) {
                if (!existing.keys.includes(pointKey)) existing.keys.push(pointKey);
                continue;
            }
            columns.set(key, {
                ...(configured ?? {
                    key,
                    keys: [pointKey],
                    label: label || pointKey,
                    order: fallbackOrder++,
                }),
                keys: Array.from(new Set([...(configured?.keys ?? []), pointKey])),
                unit: point.unit ?? configured?.unit,
            });
        }
    }
    return [...columns.values()].sort(
        (a, b) => a.order - b.order || a.label.localeCompare(b.label)
    );
};
export const getHistoryPoint = (
    record: Device.HistoryRecord,
    column: Device.HistoryPointColumn
) => {
    for (const key of column.keys) {
        if (Object.hasOwn(record.values ?? {}, key)) {
            return normalizeHistoryPoint(record.values[key], column.label);
        }
    }
    for (const key in record.values) {
        if (!Object.hasOwn(record.values, key)) continue;
        const point = normalizeHistoryPoint(record.values[key], key);
        if (point.name === column.label) return point;
    }
};
