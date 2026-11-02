import { z } from 'zod';

/** 公式中允许出现的标识符：源值变量 `x`、布尔字面量与求值器支持的函数。 */
const EXPRESSION_IDENTIFIERS: Record<string, true> = {
    x: true,
    true: true,
    false: true,
    if: true,
    min: true,
    max: true,
    abs: true,
    sqrt: true,
    round: true,
};
/** 先匹配数字字面量，避免把 `1e5` 中的 `e5` 识别为变量。 */
const EXPRESSION_TOKEN = /\d+(?:\.\d*)?(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?|[A-Za-z_]\w*/g;

function findUnknownExpressionIdentifiers(expression: string): string[] {
    const unknown = new Set<string>();
    for (const [token] of expression.matchAll(EXPRESSION_TOKEN))
        if (/^[A-Za-z_]/.test(token) && !Object.hasOwn(EXPRESSION_IDENTIFIERS, token))
            unknown.add(token);
    return [...unknown];
}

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
            .max(512, '公式不能超过 512 个字符')
            .nullish()
            .transform((expression) => expression || 'x'),
        deadband: z
            .number({ error: '死区必须是数字' })
            .min(0, '死区不能小于 0')
            .nullish()
            .transform((deadband) => deadband ?? 0),
        status: z.enum(['enabled', 'disabled'], { error: '状态无效' }).default('enabled'),
    })
    .superRefine((rule, context) => {
        const unknown = findUnknownExpressionIdentifiers(rule.expression);
        if (unknown.length)
            context.addIssue({
                code: 'custom',
                path: ['expression'],
                message: `公式只能引用变量 x，不支持：${unknown.join('、')}`,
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
