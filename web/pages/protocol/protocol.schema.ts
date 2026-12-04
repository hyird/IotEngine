import { z } from 'zod';
import {
    type CreateProtocolConfigDtoFor,
    DEVICE_TYPE_NAME_MAX_LENGTH,
    DEVICE_TYPE_REMARK_MAX_LENGTH,
    type ProtocolType,
} from './protocol.types';
import {
    configIssues,
    deviceTypeBasicSchema,
    deviceTypePollingBasicsSchema,
    isObject,
    protocolIdSchema,
    protocolTypeSchema,
} from './schemas/common.schema';
import { externalIoConfigSchema } from './schemas/external_io.schema';
import { dlt645PointCreateSchema, industrialConfigSchema } from './schemas/industrial.schema';
import { checkAddressConflict, validateModbusConfig } from './schemas/modbus.schema';
import {
    compileMqttTemplate,
    formatMqttFieldPath,
    formatMqttTemplate,
    mqttCommandPoints,
    mqttConfigSchema,
    mqttTemplateDraft,
} from './schemas/mqtt.schema';
import { formatTsapValue, validateS7Config, validateTsapValue } from './schemas/s7.schema';
import { migrateSl651Position, validateSl651Config } from './schemas/sl651.schema';

export {
    checkAddressConflict,
    compileMqttTemplate,
    deviceTypeBasicSchema,
    dlt645PointCreateSchema,
    formatMqttFieldPath,
    formatMqttTemplate,
    formatTsapValue,
    industrialConfigSchema,
    mqttCommandPoints,
    mqttConfigSchema,
    mqttTemplateDraft,
    protocolIdSchema,
    protocolTypeSchema,
    validateTsapValue,
};

const baseSchema = z.object({
    name: z
        .string()
        .trim()
        .min(1, '请输入配置名称')
        .max(DEVICE_TYPE_NAME_MAX_LENGTH, `配置名称最多${DEVICE_TYPE_NAME_MAX_LENGTH}个字符`),
    enabled: z.boolean().optional(),
    config: z.record(z.string(), z.unknown()),
    remark: z
        .string()
        .max(DEVICE_TYPE_REMARK_MAX_LENGTH, `备注最多${DEVICE_TYPE_REMARK_MAX_LENGTH}个字符`)
        .optional(),
});

function validateProtocolConfig(
    protocol: z.infer<typeof protocolTypeSchema>,
    config: Record<string, unknown>,
    context: z.RefinementCtx
) {
    if (
        protocol === 'ExternalIO' ||
        protocol === 'MQTT' ||
        protocol === 'MC' ||
        protocol === 'FINS' ||
        protocol === 'DLT645'
    ) {
        const result =
            protocol === 'ExternalIO'
                ? externalIoConfigSchema.safeParse(config)
                : protocol === 'MQTT'
                  ? mqttConfigSchema.safeParse(config)
                  : industrialConfigSchema(protocol).safeParse(config);
        for (const issue of configIssues(result)) context.addIssue(issue);
        return;
    }
    for (const issue of configIssues(deviceTypeBasicSchema(protocol).safeParse(config)))
        context.addIssue(issue);
    if (protocol === 'Modbus') validateModbusConfig(config, context, true);
    else if (protocol === 'SL651') validateSl651Config(config, context, true);
    else validateS7Config(config, context, true);
}

export const protocolCreateSchema = baseSchema
    .extend({ protocol: protocolTypeSchema })
    .superRefine((value, context) => {
        validateProtocolConfig(value.protocol, value.config, context);
    });

// PATCH 若携带 protocol 或完整/局部协议字段，按对应协议校验；仅修改基础设置时校验已出现的基础字段。
export const protocolUpdateSchema = baseSchema
    .extend({ protocol: protocolTypeSchema.optional() })
    .partial()
    .superRefine((value, context) => {
        const config = value.config;
        if (config === undefined) return;
        if (value.protocol !== undefined) {
            validateProtocolConfig(value.protocol, config, context);
            return;
        }
        for (const issue of configIssues(deviceTypePollingBasicsSchema.partial().safeParse(config)))
            context.addIssue(issue);
        if (config.funcs !== undefined || config.responseMode !== undefined) {
            validateSl651Config(config, context, false);
        }
        if (
            config.byteOrder !== undefined ||
            config.registers !== undefined ||
            config.packet !== undefined
        ) {
            validateModbusConfig(config, context, false);
        }
        if (config.plcModel !== undefined || config.areas !== undefined) {
            validateS7Config(config, context, false);
        }
        if (config.topic !== undefined || config.identityProperty !== undefined) {
            for (const issue of configIssues(mqttConfigSchema.partial().safeParse(config)))
                context.addIssue(issue);
        }
        if (config.edgeNodeModel !== undefined) {
            for (const issue of configIssues(externalIoConfigSchema.partial().safeParse(config)))
                context.addIssue(issue);
        }
    });

export function parseProtocolImport<P extends ProtocolType>(
    text: string,
    protocol: P
): CreateProtocolConfigDtoFor<P>[] {
    let rawItems: unknown;
    try {
        rawItems = JSON.parse(text);
    } catch {
        throw new Error('JSON 格式错误');
    }
    if (!Array.isArray(rawItems) || rawItems.length === 0) {
        throw new Error('文件内容为空或格式不正确');
    }
    const items: z.infer<typeof protocolCreateSchema>[] = [];
    for (let i = 0; i < rawItems.length; i++) {
        const rawItem = rawItems[i];
        if (typeof rawItem !== 'object' || rawItem === null || Array.isArray(rawItem)) {
            throw new Error(`第 ${i + 1} 项必须是对象`);
        }
        const itemProtocol = (rawItem as Record<string, unknown>).protocol;
        if (itemProtocol !== protocol) {
            const actualProtocol = typeof itemProtocol === 'string' ? itemProtocol : '未指定';
            throw new Error(
                `第 ${i + 1} 项协议类型为 ${actualProtocol}，不能导入到 ${protocol} 页面`
            );
        }
        if (protocol === 'SL651') {
            const config = (rawItem as Record<string, unknown>).config;
            if (isObject(config) && Array.isArray(config.funcs)) {
                for (const func of config.funcs) {
                    if (!isObject(func)) continue;
                    if (func.elements === null) func.elements = [];
                    if (func.responseElements === null) delete func.responseElements;
                    for (const key of ['elements', 'responseElements']) {
                        const elements = func[key];
                        if (!Array.isArray(elements)) continue;
                        for (const element of elements) {
                            if (isObject(element)) migrateSl651Position(element);
                        }
                    }
                }
            }
        }
        const parsedItem = protocolCreateSchema.safeParse(rawItem);
        if (!parsedItem.success) {
            const issue = parsedItem.error.issues[0];
            const path = issue.path.length ? `${issue.path.map(String).join('.')}：` : '';
            throw new Error(`第 ${i + 1} 项 ${path}${issue.message}`);
        }
        items.push(parsedItem.data);
    }
    return items as unknown as CreateProtocolConfigDtoFor<P>[];
}
