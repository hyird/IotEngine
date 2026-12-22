import type { SL651DictMapItem, SL651DictMapType, SL651Element } from './sl651.types';

interface FormCondition {
    bitIndex?: string;
    bitValue?: string;
}

interface FormMapItem {
    key?: string;
    label?: string;
    value?: string;
    dependsOn?: {
        operator?: 'AND' | 'OR';
        conditions?: FormCondition[];
    };
}

export function dictionaryFormValues(element: SL651Element) {
    const mapType = element.dictConfig?.mapType || 'VALUE';
    const items = (element.dictConfig?.items || [])
        .filter((item) => item && typeof item === 'object')
        .map((item) => {
            if (mapType === 'VALUE') {
                return {
                    key: item.key || '',
                    label: item.label || '',
                };
            }
            const validConditions = (item.dependsOn?.conditions || [])
                .filter(
                    (c: FormCondition) =>
                        c &&
                        typeof c === 'object' &&
                        c.bitIndex !== undefined &&
                        c.bitValue !== undefined
                )
                .map((c: FormCondition) => ({
                    bitIndex: String(c.bitIndex),
                    bitValue: String(c.bitValue),
                }));
            return {
                key: item.key || '',
                label: item.label || '',
                value: item.value || '1',
                dependsOn: {
                    operator: item.dependsOn?.operator || 'AND',
                    conditions: validConditions,
                },
            };
        });
    return { mapType, items };
}

export function dictionaryItems(values: { mapType: SL651DictMapType; items?: FormMapItem[] }) {
    return (values.items || [])
        .filter((item: FormMapItem) => {
            const key = String(item.key || '').trim();
            const label = String(item.label || '').trim();
            return key !== '' && label !== '';
        })
        .map((item: FormMapItem) => {
            if (values.mapType === 'VALUE') {
                return {
                    key: String(item.key || '').trim(),
                    label: String(item.label || '').trim(),
                };
            }
            const cleanedItem: SL651DictMapItem = {
                key: String(item.key || '').trim(),
                label: String(item.label || '').trim(),
                value: item.value || '1',
            };
            const validConditions = (item.dependsOn?.conditions || [])
                .filter(
                    (c: FormCondition) =>
                        c &&
                        typeof c === 'object' &&
                        c.bitIndex !== undefined &&
                        c.bitValue !== undefined &&
                        String(c.bitIndex).trim() !== ''
                )
                .map((c: FormCondition) => ({
                    bitIndex: String(c.bitIndex).trim(),
                    bitValue: String(c.bitValue),
                }));
            if (validConditions.length > 0) {
                cleanedItem.dependsOn = {
                    operator: item.dependsOn?.operator || 'AND',
                    conditions: validConditions,
                };
            }
            return cleanedItem;
        });
}
