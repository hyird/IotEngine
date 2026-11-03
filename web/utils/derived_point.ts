import { z } from 'zod';
import { FORMULA_CONSTANTS } from '@/utils/formula';
import { normalizeGroupName } from '@/utils/group_key';

/** 公式常量名为保留名，不能作为输入变量名（否则会被当作常量）。 */
const RESERVED_NAMES = FORMULA_CONSTANTS.map((constant) => constant.name);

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
