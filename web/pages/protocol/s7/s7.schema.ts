import { z } from 'zod';
import { isObject } from '../shared/common.schema';

export const s7AreaSchema = z
    .object({
        id: z.string().min(1, '寄存器 ID 不能为空'),
        name: z.string().min(1, '寄存器名称不能为空'),
        group: z.string().optional(),
        area: z.enum(['DB', 'V', 'MK', 'PE', 'PA', 'CT', 'TM']),
        dataType: z
            .enum([
                'BOOL',
                'INT8',
                'UINT8',
                'INT16',
                'UINT16',
                'INT32',
                'UINT32',
                'FLOAT',
                'LREAL',
                'STRING',
            ])
            .optional(),
        dbNumber: z.number().int().min(1, 'DB 编号不能小于 1').optional(),
        start: z.number().int().min(0, '起始偏移不能小于 0'),
        startBit: z.number().int().min(0, '位号不能小于 0').max(7, '位号只能是 0~7').optional(),
        size: z.number().int().min(1, '长度不能小于 1'),
        unit: z.string().optional(),
        decimals: z
            .number()
            .int()
            .min(-1, '小数位不能小于 -1')
            .max(8, '小数位不能大于 8')
            .optional(),
        writable: z.boolean().optional(),
        remark: z.string().optional(),
    })
    .superRefine((area, context) => {
        if (area.area === 'DB' && area.dbNumber === undefined)
            context.addIssue({
                code: 'custom',
                path: ['dbNumber'],
                message: 'DB 区域必须填写 DB 编号',
            });
    });

export function validateS7Config(
    config: Record<string, unknown>,
    context: z.RefinementCtx,
    requireAll: boolean
) {
    if (
        (requireAll || config.plcModel !== undefined) &&
        !['S7-200', 'S7-300', 'S7-400', 'S7-1200', 'S7-1500'].includes(
            String(config.plcModel ?? '')
        )
    )
        context.addIssue({
            code: 'custom',
            path: ['config', 'plcModel'],
            message: 'PLC型号无效',
        });
    if (requireAll || config.areas !== undefined) {
        if (!Array.isArray(config.areas)) {
            context.addIssue({
                code: 'custom',
                path: ['config', 'areas'],
                message: '寄存器必须是数组',
            });
        } else {
            const areasResult = z.array(s7AreaSchema).safeParse(config.areas);
            if (!areasResult.success)
                context.addIssue({
                    code: 'custom',
                    path: ['config', 'areas'],
                    message: areasResult.error.issues[0]?.message ?? 'S7 寄存器配置无效',
                });
        }
    }
    if (requireAll && !isObject(config.connection)) {
        context.addIssue({
            code: 'custom',
            path: ['config', 'connection'],
            message: '连接配置必须是对象',
        });
    } else if (isObject(config.connection)) {
        const connection = config.connection;
        if (
            !['STANDARD', 'COMPATIBLE', 'AUTO'].includes(String(connection.probeMode ?? 'STANDARD'))
        )
            context.addIssue({
                code: 'custom',
                path: ['config', 'connection', 'probeMode'],
                message: '连接探测模式无效',
            });
        for (const [field, label] of [
            ['handshakeTimeout', '握手超时'],
            ['directProbeTimeout', '兼容探测超时'],
        ] as const) {
            const value = connection[field] ?? 5000;
            if (!Number.isInteger(value) || Number(value) < 1000 || Number(value) > 30000)
                context.addIssue({
                    code: 'custom',
                    path: ['config', 'connection', field],
                    message: `${label}必须在 1000 - 30000 ms 之间`,
                });
        }
    }
}

const normalizeTsapValue = (value?: string) => {
    if (!value) return undefined;
    const normalized = value
        .replace(/^0x/i, '')
        .replace(/[\s.:\-_]/g, '')
        .toUpperCase();
    return normalized || undefined;
};
export const formatTsapValue = (value?: string) => {
    const normalized = normalizeTsapValue(value);
    if (!normalized || !/^[0-9A-F]{1,4}$/.test(normalized)) {
        return undefined;
    }
    return normalized.padStart(4, '0');
};
export const validateTsapValue = async (_: unknown, value?: string) => {
    if (!formatTsapValue(value)) {
        throw new Error('请输入 1-4 位十六进制 TSAP，例如 4D57 或 0200');
    }
};
