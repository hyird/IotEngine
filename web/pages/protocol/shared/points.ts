import type { DerivedPoint } from '@/utils/derived_point';
import type { Protocol } from '../protocol.types';

export function protocolDerivedPoints(item: Protocol.Item): DerivedPoint[] {
    return item.config.derivedPoints ?? [];
}

/** 原生主卡片；SL651 按功能码排列，元素分组仍保存在功能码内。 */
export function protocolPointRows(
    item: Protocol.Item
): { id: string; name: string; group?: string }[] {
    if (item.protocol === 'SL651') {
        return item.config.funcs ?? [];
    }
    if (item.protocol === 'Modbus') {
        return item.config.registers ?? [];
    }
    if (item.protocol === 'S7') {
        return item.config.areas ?? [];
    }
    return item.config.points ?? [];
}
