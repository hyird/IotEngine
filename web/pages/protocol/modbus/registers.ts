import type { RegisterDataType } from '../shared/register.types';
import type { ModbusRegister, ModbusRegisterType } from './modbus.types';

/**
 * 将南桥旧配置中的寄存器类型归一化为管理端/API 使用的标准枚举。
 * 未识别值保留给兜底展示，避免一条历史脏数据导致整个配置页崩溃。
 */
const normalizeRegisterType = (value: unknown): ModbusRegisterType | undefined => {
    if (typeof value !== 'string') return undefined;
    switch (value.trim().toUpperCase()) {
        case 'COIL':
            return 'COIL';
        case 'DISCRETE':
        case 'DISCRETE_INPUT':
            return 'DISCRETE_INPUT';
        case 'INPUT':
        case 'INPUT_REGISTER':
            return 'INPUT_REGISTER';
        case 'HOLDING':
        case 'HOLDING_REGISTER':
            return 'HOLDING_REGISTER';
        default:
            return undefined;
    }
};

export const normalizeModbusRegisters = (registers: unknown): ModbusRegister[] => {
    if (!Array.isArray(registers)) return [];
    return registers
        .filter(
            (register): register is Record<string, unknown> =>
                !!register && typeof register === 'object' && !Array.isArray(register)
        )
        .map((value) => {
            const register = value as unknown as ModbusRegister;
            const registerType = normalizeRegisterType(value.registerType);
            return registerType ? { ...register, registerType } : register;
        });
};

export const REGISTER_TYPE_ORDER: ModbusRegisterType[] = [
    'COIL',
    'DISCRETE_INPUT',
    'INPUT_REGISTER',
    'HOLDING_REGISTER',
];

export const REGISTER_TYPE_META: Record<
    ModbusRegisterType,
    {
        label: string;
        color: string;
        prefix: string;
        short: string;
    }
> = {
    COIL: { label: '0X - 线圈 (Coil)', color: 'green', prefix: '0X', short: '0X' },
    DISCRETE_INPUT: {
        label: '1X - 离散输入 (Discrete Input)',
        color: 'blue',
        prefix: '1X',
        short: '1X',
    },
    INPUT_REGISTER: {
        label: '3X - 输入寄存器 (Input Register)',
        color: 'cyan',
        prefix: '3X',
        short: '3X',
    },
    HOLDING_REGISTER: {
        label: '4X - 保持寄存器 (Holding Register)',
        color: 'orange',
        prefix: '4X',
        short: '4X',
    },
};

const UNKNOWN_REGISTER_TYPE_META = {
    label: '未知寄存器类型',
    color: 'default',
    prefix: '',
    short: '?',
};

export const getRegisterTypeMeta = (value: unknown) => {
    const registerType = normalizeRegisterType(value);
    if (registerType) return REGISTER_TYPE_META[registerType];
    const suffix = typeof value === 'string' && value.trim() ? `（${value.trim()}）` : '';
    return { ...UNKNOWN_REGISTER_TYPE_META, label: `${UNKNOWN_REGISTER_TYPE_META.label}${suffix}` };
};

export const RegisterTypeOptions = REGISTER_TYPE_ORDER.map((value) => ({
    value,
    label: REGISTER_TYPE_META[value].label,
}));

export const DataTypeOptions: {
    value: RegisterDataType;
    label: string;
    quantity: number;
}[] = [
    { value: 'BOOL', label: 'BOOL (1 bit)', quantity: 1 },
    { value: 'INT16', label: 'INT16 (16位有符号)', quantity: 1 },
    { value: 'UINT16', label: 'UINT16 (16位无符号)', quantity: 1 },
    { value: 'INT32', label: 'INT32 (32位有符号)', quantity: 2 },
    { value: 'UINT32', label: 'UINT32 (32位无符号)', quantity: 2 },
    { value: 'FLOAT32', label: 'FLOAT32 (32位浮点)', quantity: 2 },
    { value: 'INT64', label: 'INT64 (64位有符号)', quantity: 4 },
    { value: 'UINT64', label: 'UINT64 (64位无符号)', quantity: 4 },
    { value: 'DOUBLE', label: 'DOUBLE (64位浮点)', quantity: 4 },
];

export const getQuantityByDataType = (dataType: RegisterDataType): number => {
    const opt = DataTypeOptions.find((o) => o.value === dataType);
    return opt?.quantity ?? 1;
};
