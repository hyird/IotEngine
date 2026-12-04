import { z } from 'zod';

export const alertIdSchema = z.uuid({ error: 'id 必须是 UUID' });

export const alertIdsSchema = z
    .array(z.uuid({ error: '操作对象 ID 必须是 UUID' }))
    .min(1, '请至少选择一个操作对象')
    .max(1000, '单次最多操作 1000 个对象');

export const alertSeveritySchema = z.enum(['critical', 'warning', 'info']);
export const alertLogicSchema = z.enum(['and', 'or']);
export const alertStatusSchema = z.enum(['enabled', 'disabled']);
export const alertConditionTypeSchema = z.enum(['threshold', 'offline', 'rate_of_change']);
export const alertOperatorSchema = z.enum(['>', '>=', '<', '<=', '==', '!=']);
export const alertChangeDirectionSchema = z.enum(['rise', 'fall', 'any']);

export const alertConditionSchema = z
    .object({
        type: alertConditionTypeSchema,
        elementKey: z.string().trim().max(128).optional(),
        operator: alertOperatorSchema.optional(),
        value: z.union([z.string().max(128), z.number(), z.boolean()]).optional(),
        duration: z.coerce.number().int().min(1).max(86400).optional(),
        changeRate: z.union([z.string().max(128), z.number()]).optional(),
        changeDirection: alertChangeDirectionSchema.optional(),
        bitIndex: z.coerce.number().int().min(0).max(62).optional(),
    })
    .superRefine((condition, context) => {
        if (condition.type === 'offline') return;
        if (!condition.elementKey?.trim()) {
            context.addIssue({ code: 'custom', path: ['elementKey'], message: '请选择告警要素' });
        }
        if (condition.type === 'threshold') {
            if (!condition.operator) {
                context.addIssue({
                    code: 'custom',
                    path: ['operator'],
                    message: '请选择告警比较符',
                });
            }
            const raw = condition.value === undefined ? '' : String(condition.value).trim();
            if (!raw) {
                context.addIssue({ code: 'custom', path: ['value'], message: '告警阈值不能为空' });
            }
        }
    });

export const alertRuleSaveSchema = z.object({
    name: z.string().trim().min(1, '规则名称不能为空').max(128, '规则名称最多128个字符'),
    device_id: z.uuid({ error: '请选择关联设备' }),
    severity: alertSeveritySchema.default('warning'),
    conditions: z.array(alertConditionSchema).min(1, '至少配置一个告警条件'),
    logic: alertLogicSchema.default('and'),
    silence_duration: z.coerce.number().int().min(0).max(86400).default(300),
    recovery_condition: z.string().max(32).optional(),
    recovery_wait_seconds: z.coerce.number().int().min(0).max(86400).optional(),
    status: alertStatusSchema.optional(),
    remark: z.string().max(500).optional(),
});

export const alertTemplateSaveSchema = z.object({
    name: z.string().trim().min(1, '模板名称不能为空').max(128, '模板名称最多128个字符'),
    category: z.string().max(64).optional(),
    description: z.string().max(500).optional(),
    severity: alertSeveritySchema.default('warning'),
    conditions: z.array(alertConditionSchema).min(1, '至少配置一个告警条件'),
    logic: alertLogicSchema.default('and'),
    silence_duration: z.coerce.number().int().min(0).max(86400).default(300),
    recovery_condition: z.string().max(32).optional(),
    recovery_wait_seconds: z.coerce.number().int().min(0).max(86400).optional(),
    applicable_protocols: z.array(z.string()).optional(),
    protocol_config_id: z.union([z.uuid({ error: '协议配置无效' }), z.literal('')]).optional(),
});

export const applyTemplateSchema = z.object({
    template_id: z.uuid({ error: '请选择告警模板' }),
    device_ids: alertIdsSchema,
});

export const alertQueryParamsSchema = z
    .object({
        page: z.coerce.number().int().min(1).optional(),
        pageSize: z.coerce.number().int().min(1).max(100).optional(),
        keyword: z.string().max(256).optional(),
        deviceId: alertIdSchema.optional(),
        ruleId: alertIdSchema.optional(),
        status: z.string().max(32).optional(),
        severity: z.string().max(32).optional(),
        category: z.string().max(64).optional(),
    })
    .passthrough();
