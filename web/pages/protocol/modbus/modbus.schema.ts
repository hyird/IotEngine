import { z } from 'zod';
import { isObject } from '../shared/common.schema';
import type { ModbusRegister, ModbusRegisterType } from './modbus.types';

export const modbusRegisterSchema = z.object({
    id: z.string().min(1, '寄存器 ID 不能为空'),
    name: z.string().min(1, '寄存器名称不能为空'),
    registerType: z.enum(['COIL', 'DISCRETE_INPUT', 'HOLDING_REGISTER', 'INPUT_REGISTER']),
    dataType: z.enum([
        'BOOL',
        'INT16',
        'UINT16',
        'INT32',
        'UINT32',
        'FLOAT32',
        'INT64',
        'UINT64',
        'DOUBLE',
    ]),
    address: z
        .number()
        .int('寄存器地址必须是整数')
        .min(0, '寄存器地址不能小于 0')
        .max(65535, '寄存器地址不能大于 65535'),
    quantity: z
        .number()
        .int('寄存器数量必须是整数')
        .min(1, '寄存器数量不能小于 1')
        .max(4, '寄存器数量不能大于 4'),
});

export function validateModbusConfig(
    config: Record<string, unknown>,
    context: z.RefinementCtx,
    requireAll: boolean
) {
    if (
        (requireAll || config.byteOrder !== undefined) &&
        ![
            'BIG_ENDIAN',
            'LITTLE_ENDIAN',
            'BIG_ENDIAN_BYTE_SWAP',
            'LITTLE_ENDIAN_BYTE_SWAP',
        ].includes(String(config.byteOrder ?? ''))
    )
        context.addIssue({
            code: 'custom',
            path: ['config', 'byteOrder'],
            message: '字节序无效',
        });
    if (requireAll || config.registers !== undefined) {
        const registersResult = z.array(modbusRegisterSchema).safeParse(config.registers);
        if (!registersResult.success)
            context.addIssue({
                code: 'custom',
                path: ['config', 'registers'],
                message: registersResult.error.issues[0]?.message ?? '寄存器配置无效',
            });
    }
    if (config.packet !== undefined && !isObject(config.packet))
        context.addIssue({
            code: 'custom',
            path: ['config', 'packet'],
            message: '组包配置必须是对象',
        });
}

/** 检查寄存器地址是否冲突 */
export const checkAddressConflict = (
    registers: ModbusRegister[],
    newRegister: {
        registerType: ModbusRegisterType;
        address: number;
        quantity: number;
    },
    excludeId?: string
): {
    conflict: boolean;
    conflictWith?: ModbusRegister;
} => {
    const newStart = newRegister.address;
    const newEnd = newRegister.address + newRegister.quantity - 1;
    for (const reg of registers) {
        // 跳过自身（编辑模式）
        if (excludeId && reg.id === excludeId) continue;
        // 只检查同类型寄存器
        if (reg.registerType !== newRegister.registerType) continue;
        const existStart = reg.address;
        const existEnd = reg.address + reg.quantity - 1;
        // 检查地址范围是否重叠
        if (!(newEnd < existStart || newStart > existEnd)) {
            return { conflict: true, conflictWith: reg };
        }
    }
    return { conflict: false };
};
