import { z } from 'zod';
import { derivedPointSchema } from '@/utils/derived_point';
import { deviceTypeStorageBasicsSchema } from '../shared/common.schema';
import { validateMqttCommands } from './command.schema';
import { MQTT_SUBSCRIPTION_QOS } from './mqtt.types';
import { mqttReportMappings, mqttTimeField } from './report.schema';

const mqttSubscriptionQosSchema = z.literal(MQTT_SUBSCRIPTION_QOS, {
    error: 'MQTT 订阅 QoS 必须是 1 或 2',
});

const mqttTopicSchema = z
    .string()
    .min(1)
    .max(1024)
    .refine(
        (value) =>
            !value.includes('\0') &&
            value
                .split('/')
                .every(
                    (level, index, levels) =>
                        !/[+#]/.test(level) ||
                        level === '+' ||
                        (level === '#' && index === levels.length - 1)
                ),
        'Topic 通配符须独占一层，# 只能位于最后一层'
    );

const mqttCommandTopicSchema = mqttTopicSchema.refine(
    (value) => !/[+#]/.test(value),
    '指令 Topic 不允许通配符'
);

const mqttPathSchema = z
    .string()
    .max(256)
    .refine(
        (value) =>
            !value.startsWith('/') || (!/~(?![01])/.test(value) && value.split('/').length <= 33),
        'JSON Pointer 转义无效或超过 32 层'
    );

const mqttJsonInput = (value: unknown) => {
    if (typeof value !== 'string') return value;
    if (!value.trim()) return undefined;
    try {
        return JSON.parse(value);
    } catch {
        return value;
    }
};
export const mqttConfigSchema = deviceTypeStorageBasicsSchema
    .extend({
        identityProperty: z.string().min(1).max(100),
        reports: z
            .array(
                z.object({
                    id: z.uuid(),
                    name: z.string().trim().min(1).max(100),
                    topic: mqttTopicSchema,
                    reportTemplate: z.string().min(1).max(16384),
                    pointFields: z
                        .array(z.object({ pointId: z.uuid(), field: mqttPathSchema }))
                        .min(1)
                        .max(256),
                    qos: mqttSubscriptionQosSchema,
                    deviceCodeField: mqttPathSchema.optional(),
                    identitySource: z.enum(['bound', 'payload', 'topic']).optional(),
                    topicDeviceSegment: z.number().int().min(0).optional(),
                    timeField: mqttPathSchema.optional(),
                    timeSource: z.enum(['payload', 'received']).optional(),
                    timeFormat: z.enum(['unix_ms', 'unix_s', 'iso8601']).optional(),
                })
            )
            .min(1)
            .max(32)
            .optional(),
        derivedPoints: z
            .array(z.lazy(() => derivedPointSchema))
            .max(32)
            .optional(),
        pointOrder: z.array(z.uuid()).optional(),
        pointVisibility: z.record(z.string(), z.boolean()).optional(),
        topic: mqttTopicSchema,
        recordsPath: mqttPathSchema.optional(),
        deviceCodeField: mqttPathSchema.optional(),
        identitySource: z.enum(['bound', 'payload', 'topic']).optional(),
        topicDeviceSegment: z.number().int().min(0).max(1024).optional(),
        payloadFormat: z.enum(['json', 'text', 'binary']).optional(),
        delimiter: z.string().min(1).max(8).optional(),
        recordDelimiter: z.string().min(1).max(8).optional(),
        recordLength: z.number().int().min(0).max(1048576).optional(),
        timeField: mqttPathSchema.optional(),
        timeSource: z.enum(['payload', 'received']).optional(),
        timeFormat: z.enum(['unix_ms', 'unix_s', 'iso8601']).optional(),
        commandTopic: z.union([z.literal(''), mqttCommandTopicSchema]).optional(),
        commandTemplate: z.string().max(16384).optional(),
        parameters: z
            .array(
                z.object({
                    name: z
                        .string()
                        .min(1)
                        .refine(
                            (name) =>
                                name === name.trim() &&
                                !/[\r\n\t]/.test(name) &&
                                new TextEncoder().encode(name).length <= 100,
                            '固有属性名须为 1–100 字节且不能有首尾空格'
                        ),
                    dataType: z.enum(['STRING', 'DOUBLE', 'BOOL', 'JSON']),
                })
            )
            .max(256)
            .optional(),
        deviceParameters: z.never().optional(),
        commands: z
            .array(
                z.object({
                    id: z.uuid(),
                    name: z.string().trim().min(1).max(100),
                    topic: mqttCommandTopicSchema,
                    template: z.string().min(1).max(16384),
                    requiredPointIds: z.array(z.uuid()).max(256),
                    response: z.preprocess(
                        mqttJsonInput,
                        z
                            .object({
                                topic: mqttTopicSchema.refine(
                                    (topic) => !/[+#]/.test(topic) && !topic.includes('{point:'),
                                    '回执须为具体设备 Topic'
                                ),
                                matchFields: z.array(mqttPathSchema).min(1).max(16),
                                codeField: mqttPathSchema.min(1),
                                successCode: z
                                    .number()
                                    .int()
                                    .min(-9007199254740991)
                                    .max(9007199254740991),
                                timeoutMs: z.number().int().min(1000).max(120000).optional(),
                            })
                            .optional()
                    ),
                })
            )
            .max(32)
            .optional(),
        reportTemplate: z.string().max(16384).optional(),
        qos: mqttSubscriptionQosSchema,
        points: z
            .array(
                z.object({
                    id: z.uuid(),
                    name: z.string().trim().min(1).max(100),
                    group: z.string().optional(),
                    field: mqttPathSchema,
                    scale: z.never().optional(),
                    offset: z.never().optional(),
                    dataType: z.enum(['BOOL', 'STRING', 'DOUBLE']),
                    unit: z.string().max(32).optional(),
                    writable: z.boolean().optional(),

                    enumValues: z
                        .array(
                            z.object({ input: z.string().max(256), output: z.string().max(256) })
                        )
                        .max(64)
                        .optional(),
                })
            )
            .max(256),
    })
    .superRefine((config, context) => {
        const parameterNames = new Set<string>();
        config.parameters?.forEach((parameter, index) => {
            if (parameterNames.has(parameter.name))
                context.addIssue({
                    code: 'custom',
                    path: ['parameters', index, 'name'],
                    message: '固有属性名不能重复',
                });
            parameterNames.add(parameter.name);
        });
        const format = config.payloadFormat ?? 'json';
        const identity = config.identitySource ?? (config.deviceCodeField ? 'payload' : 'bound');
        const issue = (path: (string | number)[], message: string) =>
            context.addIssue({ code: 'custom', path, message });
        if (
            !config.parameters?.some(
                (property) =>
                    property.name === config.identityProperty && property.dataType === 'STRING'
            )
        )
            issue(['identityProperty'], '请选择文本类型的固有属性作为设备标识符');
        const checkTopic = (topic: string, path: (string | number)[], controlPoints = false) => {
            for (const level of topic.split('/')) {
                if (level.startsWith('{param:') && level.endsWith('}')) {
                    const property = config.parameters?.find(
                        (property) => property.name === level.slice(7, -1)
                    );
                    if (!property || property.dataType === 'JSON')
                        issue(path, `Topic 引用了未定义或非标量的固有属性：${level.slice(7, -1)}`);
                } else if (
                    /[{}]/.test(level) &&
                    !(controlPoints && level.startsWith('{point:') && level.endsWith('}'))
                )
                    issue(path, 'Topic 只能引用用户定义的属性，且须独占一层');
            }
        };
        checkTopic(config.topic, ['topic']);
        if (config.commandTopic) checkTopic(config.commandTopic, ['commandTopic']);
        config.commands?.forEach((command, index) => {
            checkTopic(command.topic, ['commands', index, 'topic'], true);
            if (command.response)
                checkTopic(command.response.topic, ['commands', index, 'response', 'topic']);
        });
        const selector = (value: string, path: (string | number)[]) => {
            if (format === 'text' && (!/^(0|[1-9]\d*)$/.test(value) || Number(value) > 4096))
                issue(path, '文本字段填写从 0 开始的列号，最多 4096');
            if (format === 'binary') {
                const match =
                    /^(0|[1-9]\d*):(1|[1-9]\d*):(UINT|INT|FLOAT|UTF8|HEX)(?::(LE|BE))?$/.exec(
                        value
                    );
                if (!match) {
                    issue(path, '格式：偏移:长度:编码:字节序，例如 0:2:UINT:LE');
                    return;
                }
                const offset = Number(match[1]),
                    length = Number(match[2]),
                    encoding = match[3];
                if (
                    offset + length > 1048576 ||
                    (config.recordLength && offset + length > config.recordLength) ||
                    ((encoding === 'UINT' || encoding === 'INT') && ![1, 2, 4].includes(length)) ||
                    (encoding === 'FLOAT' && ![4, 8].includes(length))
                )
                    issue(path, '二进制字段长度无效或超出记录边界');
            }
        };
        if (identity === 'payload') {
            if (!config.deviceCodeField) issue(['deviceCodeField'], '请输入设备标识字段');
            else selector(config.deviceCodeField, ['deviceCodeField']);
        }
        if (identity === 'bound' && /[+#]/.test(config.topic))
            issue(['identitySource'], '通配 Topic 需要从 Topic 或负载识别设备');
        if (format !== 'json' && config.recordsPath) issue(['recordsPath'], '记录路径仅用于 JSON');
        if (config.timeField) selector(config.timeField, ['timeField']);
        const ids = new Set<string>();
        const fields = new Set<string>();
        if (config.reportTemplate !== undefined) {
            if (format !== 'json') issue(['reportTemplate'], '上报模板仅用于 JSON');
            try {
                const report = mqttReportMappings(
                    config.reportTemplate,
                    config.identityProperty,
                    parameterNames
                );
                mqttTimeField(config.timeSource, report.timeField, config.timeField);
            } catch (error) {
                issue(['reportTemplate'], (error as Error).message);
            }
        }
        if (!config.reportTemplate) {
            try {
                mqttTimeField(config.timeSource, undefined, config.timeField);
            } catch (error) {
                issue(['timeSource'], (error as Error).message);
            }
        }
        config.reports?.forEach((report, index) => {
            try {
                const mapping = mqttReportMappings(
                    report.reportTemplate,
                    config.identityProperty,
                    parameterNames
                );
                mqttTimeField(report.timeSource, mapping.timeField, report.timeField);
            } catch (error) {
                issue(['reports', index, 'reportTemplate'], (error as Error).message);
            }
        });
        const { namedTemplate, commandPoints } = validateMqttCommands(
            config,
            parameterNames,
            issue
        );
        const names = new Set<string>();
        config.points.forEach((point, index) => {
            const inputs = new Set<string>(),
                outputs = new Set<string>();
            point.enumValues?.forEach((value, valueIndex) => {
                const output =
                    point.dataType === 'DOUBLE'
                        ? value.output !== '' && Number.isFinite(Number(value.output))
                            ? String(Number(value.output))
                            : undefined
                        : point.dataType === 'BOOL'
                          ? ['true', '1'].includes(value.output)
                              ? 'true'
                              : ['false', '0'].includes(value.output)
                                ? 'false'
                                : undefined
                          : value.output;
                if (inputs.has(value.input) || output === undefined || outputs.has(output))
                    issue(
                        ['points', index, 'enumValues', valueIndex],
                        '枚举原值、转换值须唯一且符合点位类型'
                    );
                inputs.add(value.input);
                if (output !== undefined) outputs.add(output);
            });
            if (point.field) selector(point.field, ['points', index, 'field']);
            else if (format !== 'json' || config.reportTemplate === undefined)
                issue(['points', index, 'field'], '未绑定上报的属性需要 JSON 上报模板');
            if (namedTemplate && names.has(point.name))
                issue(['points', index, 'name'], '使用名称占位符时点位名称必须唯一');
            names.add(point.name);
            if (
                ids.has(point.id) ||
                (point.field && (fields.has(point.field) || point.field === config.deviceCodeField))
            )
                context.addIssue({
                    code: 'custom',
                    path: ['points', index],
                    message: '点位标识和字段必须唯一，不能占用设备标识字段',
                });
            if (point.writable && !config.commandTopic && !commandPoints.has(point.id))
                context.addIssue({
                    code: 'custom',
                    path: ['commandTopic'],
                    message: '可写点位需要指令 Topic',
                });
            ids.add(point.id);
            if (point.field) fields.add(point.field);
        });
    });
