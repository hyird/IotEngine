import type { Device } from '../device.types';

export interface CommandElement {
    required?: boolean;
    _key: string;
    elementId: string;
    name: string;
    value: string;
    unit?: string;
    options?: Device.CommandOperationElement['options'];
    dataType?: string;
    size?: number;
    encode?: string;
    length?: number;
    digits?: number;
}

const INTEGER_RANGES: Record<string, [bigint, bigint]> = {
    INT8: [-128n, 127n],
    UINT8: [0n, 255n],
    INT16: [-32768n, 32767n],
    UINT16: [0n, 65535n],
    INT32: [-2147483648n, 2147483647n],
    UINT32: [0n, 4294967295n],
    INT64: [-9223372036854775808n, 9223372036854775807n],
    UINT64: [0n, 18446744073709551615n],
};
const HEX_VALUE_PATTERN = /^[0-9a-fA-F]+$/;
const INTEGER_VALUE_PATTERN = /^[+-]?\d+$/;
const DECIMAL_VALUE_PATTERN = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;

const parseBigIntStrict = (value: string): bigint | null => {
    if (!INTEGER_VALUE_PATTERN.test(value)) return null;
    try {
        return BigInt(value);
    } catch {
        return null;
    }
};

export const validateValue = (element: CommandElement): string | null => {
    const value = element.value.trim();
    if (!value) return `「${element.name}」值不能为空`;
    if (element.dataType === 'BOOL') {
        return value === '0' || value === '1'
            ? null
            : `「${element.name}」BOOL 类型只能输入 0 或 1`;
    }
    if (element.dataType) {
        if (element.dataType === 'STRING') {
            if (
                typeof element.size === 'number' &&
                element.size > 0 &&
                new TextEncoder().encode(value).byteLength > element.size
            )
                return `「${element.name}」STRING 长度不能超过 ${element.size} 字节`;
            return null;
        }
        const range = INTEGER_RANGES[element.dataType];
        if (range) {
            const parsed = parseBigIntStrict(value);
            if (parsed === null) return `「${element.name}」请输入有效整数`;
            if (parsed < range[0] || parsed > range[1])
                return `「${element.name}」${element.dataType} 范围 ${range[0]} ~ ${range[1]}`;
            return null;
        }
        const number = DECIMAL_VALUE_PATTERN.test(value) ? Number(value) : Number.NaN;
        if (!Number.isFinite(number)) return `「${element.name}」请输入有效数字`;
        if (
            (element.dataType === 'FLOAT32' || element.dataType === 'FLOAT') &&
            !Number.isFinite(Math.fround(number))
        )
            return `「${element.name}」${element.dataType} 值超出范围`;
        return null;
    }
    if (element.encode === 'BCD') {
        const number = DECIMAL_VALUE_PATTERN.test(value) ? Number(value) : Number.NaN;
        if (!Number.isFinite(number)) return `「${element.name}」BCD 编码只能输入数字`;
        if (number < 0) return `「${element.name}」BCD 编码不支持负数`;
        const digits = Math.max(0, Math.min(8, element.digits ?? 0));
        const length = Math.max(1, element.length ?? 1);
        if (Math.round(Math.abs(number) * 10 ** digits) >= 10 ** (length * 2))
            return `「${element.name}」BCD 编码长度超出 ${length} 字节`;
        return null;
    }
    if (element.encode) {
        if (!HEX_VALUE_PATTERN.test(value))
            return `「${element.name}」${element.encode} 编码只能输入十六进制字符`;
        if (
            typeof element.length === 'number' &&
            element.length > 0 &&
            value.length > element.length * 2
        )
            return `「${element.name}」${element.encode} 编码长度不能超过 ${element.length} 字节`;
        return null;
    }
    return DECIMAL_VALUE_PATTERN.test(value) && Number.isFinite(Number(value))
        ? null
        : `「${element.name}」请输入有效数字`;
};
