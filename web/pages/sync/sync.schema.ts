import { z } from 'zod';
import { findFormulaIssue, formulaVariables } from '@/utils/formula';

/** 同步规则公式唯一可引用的变量（源点位值）。 */
export const SYNC_FORMULA_VARIABLES = ['x'] as const;

const optionalLimit = (label: string) =>
    z
        .number({ error: `${label}必须是数字` })
        .refine(Number.isFinite, `${label}必须是有限数值`)
        .nullish()
        .transform((limit) => limit ?? null);

export const syncRuleSchema = z
    .object({
        name: z
            .string({ error: '请输入规则名称' })
            .trim()
            .min(1, '请输入规则名称')
            .max(128, '规则名称不能超过 128 个字符'),
        source_device_id: z.uuid({ error: '请选择源设备' }),
        source_point_id: z
            .string({ error: '请选择源点位' })
            .trim()
            .min(1, '请选择源点位')
            .max(64, '源点位无效'),
        target_device_id: z.uuid({ error: '请选择目标设备' }),
        target_point_id: z.uuid({ error: '请选择目标点位' }),
        expression: z
            .string({ error: '公式无效' })
            .trim()
            .nullish()
            .transform((expression) => expression || 'x'),
        deadband: z
            .number({ error: '死区必须是数字' })
            .min(0, '死区不能小于 0')
            .nullish()
            .transform((deadband) => deadband ?? 0),
        lower_limit: optionalLimit('写入下限'),
        upper_limit: optionalLimit('写入上限'),
        status: z.enum(['enabled', 'disabled'], { error: '状态无效' }).default('enabled'),
    })
    .superRefine((rule, context) => {
        const issue = findFormulaIssue(rule.expression, SYNC_FORMULA_VARIABLES);
        if (issue)
            context.addIssue({ code: 'custom', path: ['expression'], message: issue.message });
        else if (!formulaVariables(rule.expression)?.includes('x'))
            context.addIssue({
                code: 'custom',
                path: ['expression'],
                message: '公式必须引用变量 x',
            });
        if (
            rule.lower_limit !== null &&
            rule.upper_limit !== null &&
            rule.lower_limit > rule.upper_limit
        )
            context.addIssue({
                code: 'custom',
                path: ['upper_limit'],
                message: '写入上限不能小于下限',
            });
        if (
            rule.source_device_id === rule.target_device_id &&
            rule.source_point_id === rule.target_point_id
        )
            context.addIssue({
                code: 'custom',
                path: ['target_point_id'],
                message: '目标点位不能与源点位相同',
            });
    });
