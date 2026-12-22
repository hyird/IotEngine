import type { S7Area, S7AreaDataType, S7AreaType, S7PlcModel } from './s7.types';

export const normalizeAreaTypeForPlcModel = (
    plcModel?: S7PlcModel,
    areaType?: S7AreaType
): S7AreaType | undefined => {
    if (!areaType) {
        return areaType;
    }
    if (plcModel === 'S7-200' && areaType === 'DB') {
        return 'V';
    }
    return areaType;
};

const areaDataTypeSizeMap: Record<S7AreaDataType, number> = {
    BOOL: 1,
    INT8: 1,
    UINT8: 1,
    INT16: 2,
    UINT16: 2,
    INT32: 4,
    UINT32: 4,
    FLOAT: 4,
    LREAL: 8,
    STRING: 1,
};

export const getDataTypeSize = (dataType?: S7AreaDataType) =>
    dataType ? (areaDataTypeSizeMap[dataType] ?? 1) : 1;

export const writableAreaTypes: S7AreaType[] = ['DB', 'V', 'MK', 'PA'];

export const bitOnlyAreaTypes: S7AreaType[] = ['PE', 'PA'];

export const normalizeS7DataType = (value?: string): S7AreaDataType => {
    if (value === 'LREAL' || value === 'DOUBLE') {
        return 'LREAL';
    }
    if (
        value === 'BOOL' ||
        value === 'INT8' ||
        value === 'UINT8' ||
        value === 'INT16' ||
        value === 'UINT16' ||
        value === 'INT32' ||
        value === 'UINT32' ||
        value === 'FLOAT' ||
        value === 'STRING'
    ) {
        return value;
    }
    return 'INT16';
};

export const supportsS7Decimals = (dataType?: S7AreaDataType) =>
    dataType === 'FLOAT' || dataType === 'LREAL';

export const supportsBitAddress = (areaType?: S7AreaType, dataType?: S7AreaDataType) =>
    dataType === 'BOOL' && !!areaType && areaType !== 'CT' && areaType !== 'TM';

export const getAreaTypeOptions = (
    plcModel?: S7PlcModel
): {
    value: S7AreaType;
    label: string;
}[] => {
    if (plcModel === 'S7-200') {
        return [
            { value: 'V', label: 'V（变量存储器）' },
            { value: 'MK', label: 'M（MK，标记位）' },
            { value: 'PE', label: 'I（PE，系统输入）' },
            { value: 'PA', label: 'Q（PA，系统输出）' },
            { value: 'CT', label: 'C（CT，计数器）' },
            { value: 'TM', label: 'T（TM，定时器）' },
        ];
    }
    return [
        { value: 'DB', label: 'DB（数据块）' },
        { value: 'MK', label: 'M（MK，标记位）' },
        { value: 'PE', label: 'I（PE，系统输入）' },
        { value: 'PA', label: 'Q（PA，系统输出）' },
        { value: 'CT', label: 'C（CT，计数器）' },
        { value: 'TM', label: 'T（TM，定时器）' },
    ];
};

const areaDataTypeOptions: {
    value: S7AreaDataType;
    label: string;
}[] = [
    { value: 'BOOL', label: '布尔（BOOL）' },
    { value: 'INT8', label: '8位整型（INT8）' },
    { value: 'UINT8', label: '8位无符号整型（UINT8）' },
    { value: 'INT16', label: '16位有符号整型（INT16）' },
    { value: 'UINT16', label: '16位无符号整型（UINT16）' },
    { value: 'INT32', label: '32位有符号整型（INT32）' },
    { value: 'UINT32', label: '32位无符号整型（UINT32）' },
    { value: 'FLOAT', label: '浮点（FLOAT）' },
    { value: 'LREAL', label: '双精度（LREAL）' },
    { value: 'STRING', label: '字符串（STRING）' },
];

export const getAreaDataTypeOptions = (
    areaType?: S7AreaType
): {
    value: S7AreaDataType;
    label: string;
}[] => {
    if (areaType === 'CT' || areaType === 'TM') {
        return areaDataTypeOptions.filter((item) => item.value === 'UINT16');
    }
    if (bitOnlyAreaTypes.includes(areaType || 'DB')) {
        return areaDataTypeOptions.filter((item) => item.value === 'BOOL');
    }
    return areaDataTypeOptions;
};

const areaAddressPrefixMap: Record<
    S7AreaType,
    {
        bool: string;
        number: string;
    }
> = {
    DB: { bool: 'X', number: 'DB' },
    V: { bool: 'V', number: 'V' },
    MK: { bool: 'M', number: 'M' },
    PE: { bool: 'I', number: 'I' },
    PA: { bool: 'Q', number: 'Q' },
    CT: { bool: 'C', number: 'C' },
    TM: { bool: 'T', number: 'T' },
};

export const areaAddressHintMap: Record<S7AreaType, string> = {
    DB: 'DB1.DBX0.0、DB1.DBW10、DB1.DBD0、DB1.DBD1（LREAL，DBD 为4字节）',
    V: 'V0.0、VB10、VW20、VD30',
    MK: 'M0.0、MB10、MW20、MD30',
    PE: 'I0.0、IB10、IW20、ID30',
    PA: 'Q0.0、QB10、QW20、QD30',
    CT: 'C0、C1',
    TM: 'T0、T1',
};

const areaAddressTypeMap: Record<S7AreaDataType, string> = {
    BOOL: 'X',
    INT8: 'B',
    UINT8: 'B',
    INT16: 'W',
    UINT16: 'W',
    INT32: 'D',
    UINT32: 'D',
    FLOAT: 'D',
    LREAL: 'D',
    STRING: 'B',
};

export const getAreaAddressSample = (
    areaType?: S7AreaType,
    dataType?: S7AreaDataType,
    dbNumber?: number,
    start?: number,
    bit?: number
) => {
    if (!areaType) return '';
    const safeStart = typeof start === 'number' ? start : 0;
    const safeBit = typeof bit === 'number' ? bit : 0;
    const area = areaAddressPrefixMap[areaType];
    const suffix = areaAddressTypeMap[dataType || 'INT16'];
    if (areaType === 'CT' || areaType === 'TM') {
        return `${area.number}${safeStart}`;
    }
    if (areaType === 'DB') {
        if (!dbNumber) return '';
        if (suffix === 'X') return `DB${dbNumber}.DBX${safeStart}.${safeBit}`;
        return `DB${dbNumber}.DB${suffix}${safeStart}`;
    }
    if (areaType === 'V') {
        if (suffix === 'X') return `V${safeStart}.${safeBit}`;
        return `V${suffix}${safeStart}`;
    }
    if (suffix === 'X') return `${area.bool}${safeStart}.${safeBit}`;
    return `${area.number}${suffix}${safeStart}`;
};

export const getAddressSuffixExample = (areaType?: S7AreaType, dataType?: S7AreaDataType) => {
    if (!areaType) return '';
    const area = areaAddressPrefixMap[areaType];
    if (areaType === 'CT' || areaType === 'TM') return '';
    const suffix = areaAddressTypeMap[dataType || 'INT16'];
    if (areaType === 'V') {
        if (suffix === 'X') return 'V0.0';
        return `V${suffix}0`;
    }
    if (suffix === 'X') return `${area.bool}X.0`;
    return `${area.number}${suffix}0`;
};

export const getAddressRuleText = (areaType: S7AreaType | undefined, isBool: boolean) => {
    if (areaType === 'DB') {
        return isBool ? '请输入 DB 位号（如 DB1.DBX0.0）' : '请输入 DB 字节偏移（如 DB1.DBW10）';
    }
    if (areaType === 'V') {
        return isBool ? '请输入 V 位地址（如 V0.0）' : '请输入 V 偏移（如 VB10 / VW20）';
    }
    if (areaType === 'CT') {
        return '请输入计数器地址（如 C0）';
    }
    if (areaType === 'TM') {
        return '请输入定时器地址（如 T0）';
    }
    return isBool ? '请输入位地址（如 M0.0/I0.1/Q1.2）' : '请输入字节偏移';
};

export const getAreaAddressRangeText = (area: S7Area) => {
    const dataType = normalizeS7DataType(area.dataType);
    const start = typeof area.start === 'number' && area.start >= 0 ? area.start : 0;
    const size =
        typeof area.size === 'number' && area.size > 0 ? area.size : getDataTypeSize(dataType) || 1;
    const end =
        dataType === 'STRING'
            ? start + Math.max(size, 1) - 1
            : dataType === 'LREAL'
              ? start + 1
              : start;
    const startBit = typeof area.startBit === 'number' ? area.startBit : 0;
    const startAddress = getAreaAddressSample(area.area, dataType, area.dbNumber, start, startBit);
    const endAddress = getAreaAddressSample(area.area, dataType, area.dbNumber, end, startBit);
    return {
        start: startAddress || '地址异常',
        end: endAddress || '地址异常',
    };
};
