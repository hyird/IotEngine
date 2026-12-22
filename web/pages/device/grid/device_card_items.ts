import type { DeviceCardItem } from '@/components/device_card';
import type { Device } from '../device.types';

const WIDE_DEVICE_CARD_ITEM_COUNT = 20;
const getDeviceDisplayElementCount = (device: Device.Overview) =>
    device.cardPointIds?.length ?? device.element_count ?? device.elements?.length ?? 0;

export const getDeviceSpan = (device: Device.Overview) =>
    getDeviceDisplayElementCount(device) >= WIDE_DEVICE_CARD_ITEM_COUNT ? 2 : 1;

export const getDeviceCardElements = (device: Device.Overview) => {
    const ids = device.cardPointIds && new Set(device.cardPointIds);
    return (device.elements ?? []).filter(
        (element) => element.visible !== false && (!ids || (element.id && ids.has(element.id)))
    );
};
export const getExternalIoDerivedStart = (
    device: Device.Overview,
    elements: ReturnType<typeof getDeviceCardElements>
) => {
    const count = device.element_count;
    if (
        device.protocol_type !== 'ExternalIO' ||
        count === undefined ||
        !Number.isInteger(count) ||
        count < 0 ||
        !device.elements ||
        count > device.elements.length
    ) {
        return -1;
    }
    const native = new Set(device.elements.slice(0, count));
    return elements.findIndex((element) => !native.has(element));
};

const formatElementDisplay = (element: Device.Element): { value: string; unit?: string } => {
    if (element.value === null || element.value === undefined || element.value === '') {
        return { value: '-' };
    }
    if (element.dictConfig?.mapType === 'VALUE') {
        const mapped = element.dictConfig.items.find(
            (item) => item.key === String(element.value)
        )?.label;
        if (mapped) return { value: mapped };
    }
    const numeric = Number(element.value);
    const value =
        !Number.isNaN(numeric) && element.decimals !== undefined && element.decimals >= 0
            ? numeric.toFixed(element.decimals)
            : String(element.value);
    return { value, unit: element.unit || undefined };
};

export const buildCardItems = (device: Device.Overview): DeviceCardItem[] => {
    if (device.elements?.length) {
        const elements = getDeviceCardElements(device);
        const derivedStart = getExternalIoDerivedStart(device, elements);
        return elements.map((element, index) => {
            const display = formatElementDisplay(element);
            return {
                key: index,
                label: element.name,
                children: display.value,
                unit: display.unit,
                group: element.group,
                startNewRow: index === derivedStart,
            };
        });
    }
    const count = device.element_count ?? 0;
    return count > 0 ? [{ key: 'elements', label: '采集要素', children: `${count} 个` }] : [];
};
