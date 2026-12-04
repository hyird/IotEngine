import { z } from 'zod';
import { FORMULA_CONSTANTS } from '@/utils/formula';
import { normalizeGroupName } from '@/utils/group_key';

/** 公式常量名为保留名，不能作为输入变量名（否则会被当作常量）。 */
const RESERVED_NAMES = FORMULA_CONSTANTS.map((constant) => constant.name);

export const DERIVED_DATA_TYPES = [
    'BOOL',
    'INT8',
    'UINT8',
    'INT16',
    'UINT16',
    'INT32',
    'UINT32',
    'INT64',
    'UINT64',
    'FLOAT32',
    'FLOAT64',
] as const;
export type DerivedDataType = (typeof DERIVED_DATA_TYPES)[number];
export interface DerivedOutputConfig {
    valueType: 'number' | 'boolean';
    dataType?: DerivedDataType;
    rounding?: 'round' | 'truncate';
}
export interface DerivedPoint extends DerivedOutputConfig {
    id: string;
    name: string;
    group?: string;
    unit?: string;
    unitMode: 'fixed' | 'conditional';
    unitRules?: { condition: string; unit: string }[];
    sourceAlias?: string;
    kind: 'expression' | 'average' | 'minimum' | 'maximum';
    expression?: string;
    inputs: { alias: string; pointId: string }[];
    windowSeconds?: number;
    maxAgeSeconds: number;
    visible: boolean;
}

export function derivedDataType(point: DerivedOutputConfig): DerivedDataType {
    return point.dataType ?? (point.valueType === 'boolean' ? 'BOOL' : 'FLOAT64');
}

export function isDerivedInteger(dataType: DerivedDataType): boolean {
    return dataType.startsWith('INT') || dataType.startsWith('UINT');
}

/** 与实际 double 计算链一致；64 位整数仅保证转换后的整数文本，不扩展公式精度。 */
export function convertDerivedOutput(value: number, point: DerivedOutputConfig): string {
    const dataType = derivedDataType(point);
    if (!Number.isFinite(value))
        throw new Error(`输出无效（overflow）：${dataType} 不接受非有限值`);
    if (dataType === 'BOOL') return String(value !== 0);
    if (isDerivedInteger(dataType)) {
        const magnitude = Math.abs(value);
        // 不使用 Math.round（负半值趋向正无穷），也不先加 0.5（会误舍入相邻浮点值）。
        const whole = Math.trunc(magnitude);
        const rounded =
            point.rounding === 'truncate' ? whole : whole + (magnitude - whole >= 0.5 ? 1 : 0);
        const integer = BigInt(value < 0 ? -rounded : rounded);
        const unsigned = dataType.startsWith('UINT');
        const bits = BigInt(dataType.slice(unsigned ? 4 : 3));
        const minimum = unsigned ? 0n : -(1n << (bits - 1n));
        const maximum = (1n << (unsigned ? bits : bits - 1n)) - 1n;
        if (integer < minimum || integer > maximum)
            throw new Error(`输出无效（overflow）：超出 ${dataType} 范围`);
        return integer.toString();
    }
    const converted = dataType === 'FLOAT32' ? Math.fround(value) : value;
    if (!Number.isFinite(converted)) throw new Error(`输出无效（overflow）：超出 ${dataType} 范围`);
    return String(converted);
}

export const derivedPointSchema = z
    .object({
        id: z.uuid(),
        name: z.string().trim().min(1).max(100),
        group: z
            .string()
            .optional()
            .transform((group) => normalizeGroupName(group) || undefined),
        unit: z.string().max(32).optional(),
        kind: z.enum(['expression', 'average', 'minimum', 'maximum']),
        unitMode: z.enum(['fixed', 'conditional']),
        unitRules: z
            .array(
                z.object({ condition: z.string().trim().min(1).max(512), unit: z.string().max(32) })
            )
            .max(8)
            .optional(),
        sourceAlias: z.string().optional(),
        valueType: z.enum(['number', 'boolean']),
        dataType: z.enum(DERIVED_DATA_TYPES).optional(),
        rounding: z.enum(['round', 'truncate']).optional(),
        expression: z.string().max(512).optional(),
        inputs: z
            .array(
                z.object({
                    alias: z
                        .string()
                        .regex(/^[a-zA-Z_][a-zA-Z0-9_]{0,31}$/)
                        .refine(
                            (value) => !RESERVED_NAMES.includes(value),
                            `变量名不能使用公式保留名 ${RESERVED_NAMES.join('、')}`
                        ),
                    pointId: z.uuid(),
                })
            )
            .min(1)
            .max(16),
        windowSeconds: z.number().int().min(1).max(86400).optional(),
        maxAgeSeconds: z.number().int().min(1).max(86400),
        visible: z.boolean(),
    })
    .superRefine((point, context) => {
        if (point.dataType && (point.dataType === 'BOOL') !== (point.valueType === 'boolean'))
            context.addIssue({
                code: 'custom',
                path: ['dataType'],
                message: '数据类型与结果类别不一致',
            });
        if (point.rounding && !isDerivedInteger(derivedDataType(point)))
            context.addIssue({
                code: 'custom',
                path: ['rounding'],
                message: '只有整数数据类型可设置小数处理',
            });
        if (new Set(point.inputs.map((input) => input.alias)).size !== point.inputs.length)
            context.addIssue({ code: 'custom', path: ['inputs'], message: '输入变量名不能重复' });
        if (point.kind === 'expression' && !point.expression?.trim())
            context.addIssue({ code: 'custom', path: ['expression'], message: '请输入公式' });
        if (
            point.kind !== 'expression' &&
            (!point.windowSeconds ||
                !point.inputs.some((input) => input.alias === point.sourceAlias) ||
                point.valueType !== 'number')
        )
            context.addIssue({
                code: 'custom',
                path: ['sourceAlias'],
                message: '请选择窗口计算的输入变量，并设置窗口时长和数值结果类型',
            });
        if (point.unitMode === 'conditional' && !point.unitRules?.length)
            context.addIssue({ code: 'custom', path: ['unitRules'], message: '请添加单位条件' });
    });
