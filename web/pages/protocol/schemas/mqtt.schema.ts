import { z } from 'zod';
import { derivedPointSchema } from '@/utils/derived_point';
import { normalizeGroupName } from '@/utils/group_key';
import { formatJson, type JsonValue as MqttJson, parseJson } from '@/utils/json';
import type { MqttConfig, MqttPoint, MqttTemplateDraft } from '../protocol.types';
import { deviceTypeStorageBasicsSchema } from './common.schema';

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

export function formatMqttFieldPath(field: string): string {
    if (!field) return '';
    const parts = field.startsWith('/')
        ? field
              .slice(1)
              .split('/')
              .map((part) => part.replace(/~1/g, '/').replace(/~0/g, '~'))
        : [field];
    return parts.reduce((path, part) => {
        if (/^[$_\p{ID_Start}](?:[$_\p{ID_Continue}]|\u200C|\u200D)*$/u.test(part))
            return path ? `${path}.${part}` : part;
        if (/^(0|[1-9]\d*)$/.test(part) && Number.isSafeInteger(Number(part)))
            return `${path}[${part}]`;
        return `${path}[${JSON.stringify(part)}]`;
    }, '');
}

const mqttPointer = (parts: readonly string[]) =>
    `/${parts.map((part) => part.replace(/~/g, '~0').replace(/\//g, '~1')).join('/')}`;
const mqttTemplateError = (template: string, path: string, message: string, offset = 0): never => {
    throw Object.assign(new Error(`${template}${path || '（根对象）'}: ${message}`), { offset });
};

function parseMqttTemplate(text: string, template: string): { [key: string]: MqttJson } {
    if (new TextEncoder().encode(text).length > 16384)
        mqttTemplateError(template, '', '模板不能超过 16384 UTF-8 字节');
    let value: MqttJson;
    try {
        value = parseJson(text);
    } catch (error) {
        const path =
            error instanceof Error && 'path' in error && typeof error.path === 'string'
                ? error.path
                : '';
        const offset =
            error instanceof Error && 'offset' in error && typeof error.offset === 'number'
                ? error.offset
                : 0;
        return mqttTemplateError(
            template,
            path,
            error instanceof SyntaxError
                ? '模板须为有效 JSON'
                : error instanceof Error
                  ? error.message
                  : 'JSON 无效',
            offset
        );
    }
    if (!value || typeof value !== 'object' || Array.isArray(value))
        return mqttTemplateError(template, '', '模板根节点须为 JSON 对象');
    return value;
}

export function formatMqttTemplate(text: string): string {
    parseMqttTemplate(text, '消息模板');
    return formatJson(text);
}

function visitMqttTemplate(
    value: MqttJson,
    visit: (value: string, path: string) => void,
    parts: string[] = []
): void {
    if (typeof value === 'string') visit(value, mqttPointer(parts));
    else if (value && typeof value === 'object')
        Object.entries(value).forEach(([key, child]) => {
            visitMqttTemplate(child, visit, [...parts, key]);
        });
}

function mqttPointPlaceholder(value: string, template: string, path: string): string | undefined {
    if (!value.startsWith('$point:')) return undefined;
    const name = value.slice('$point:'.length);
    if (!name || name !== name.trim() || name.length > 100)
        mqttTemplateError(template, path, '点位占位符名称须为 1–100 个字符且不能有首尾空格');
    return name;
}

function mqttReportMappings(
    text: string,
    identityProperty: string | undefined,
    propertyNames: ReadonlySet<string>
) {
    const value = parseMqttTemplate(text, 'reportTemplate');
    const points = new Map<string, string>();
    let deviceCodeField: string | undefined;
    let timeField: string | undefined;
    visitMqttTemplate(value, (marker, path) => {
        const name = mqttPointPlaceholder(marker, 'reportTemplate', path);
        if (name !== undefined) {
            if (points.has(name))
                mqttTemplateError('reportTemplate', path, `点位占位符重复：${name}`);
            points.set(name, path);
        } else if (identityProperty && marker === `$param:${identityProperty}`) {
            if (deviceCodeField)
                mqttTemplateError('reportTemplate', path, '设备标识固有属性只能出现一次');
            deviceCodeField = path;
        } else if (marker === '$time') {
            if (timeField) mqttTemplateError('reportTemplate', path, '$time 只能出现一次');
            timeField = path;
        } else if (marker.startsWith('$param:') && propertyNames.has(marker.slice(7))) {
            // 其他固有属性只描述固定字段，不从上报覆盖设备值。
        } else if (marker.startsWith('$')) {
            mqttTemplateError('reportTemplate', path, `未知占位符：${marker}`);
        }
    });
    return { points, deviceCodeField, timeField };
}

function mqttTimeField(
    source: 'payload' | 'received' | undefined,
    marker: string | undefined,
    field?: string
) {
    if (source === 'received' && (marker || field))
        throw new Error('数据时间选择“以上报时间为准”时，不能配置 $time 或时间字段路径');
    if (source === 'payload' && !marker)
        throw new Error('数据时间选择 $time 时，上报模板必须包含一个完整的 "$time"');
    if (marker && field && marker !== mqttCanonicalField(field))
        throw new Error('$time 所在位置与保存的时间字段不一致');
    return marker ?? (field ? mqttCanonicalField(field) : '');
}

function mqttCommandReferences(text: string, names: ReadonlySet<string>) {
    const value = parseMqttTemplate(text, 'commandTemplate');
    const references = new Set<string>();
    visitMqttTemplate(value, (marker, path) => {
        const name = mqttPointPlaceholder(marker, 'commandTemplate', path);
        if (name !== undefined) {
            if (!names.has(name)) mqttTemplateError('commandTemplate', path, `未知点位：${name}`);
            references.add(name);
        } else if (marker.startsWith('$') && !marker.startsWith('$param:')) {
            mqttTemplateError('commandTemplate', path, `未知占位符：${marker}`);
        }
    });
    return references;
}
function mqttCommandTopicReferences(topic: string, names: ReadonlySet<string>): Set<string> {
    const references = new Set<string>();
    for (const level of topic.split('/')) {
        if (level.startsWith('{param:') && level.endsWith('}') && level.slice(7, -1).trim())
            continue;
        if (level.startsWith('{point:') && level.endsWith('}')) {
            const name = level.slice(7, -1);
            if (!names.has(name)) throw new Error(`控制 Topic 引用了未定义的属性：${name}`);
            references.add(name);
        } else if (/[{}]/.test(level)) {
            throw new Error('Topic 占位符须独占一层，仅支持 {param:固有属性名} 和 {point:属性名}');
        }
    }
    return references;
}

export function mqttCommandPoints(
    template: string,
    points: readonly MqttPoint[],
    topic = ''
): MqttPoint[] {
    const names = mqttCommandReferences(template, new Set(points.map((point) => point.name)));
    mqttCommandTopicReferences(topic, new Set(points.map((point) => point.name))).forEach(
        (name) => {
            names.add(name);
        }
    );
    return points.filter((point) => names.has(point.name));
}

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
                    qos: z.union([z.literal(0), z.literal(1), z.literal(2)]),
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
        qos: z.union([z.literal(0), z.literal(1), z.literal(2)]),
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
        let namedTemplate = config.reportTemplate !== undefined;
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
        if (config.commandTemplate) {
            if (format !== 'json') issue(['commandTemplate'], '指令模板仅用于 JSON');
            try {
                visitMqttTemplate(
                    parseMqttTemplate(config.commandTemplate, 'commandTemplate'),
                    (marker, path) => {
                        if (marker.startsWith('$param:') && !parameterNames.has(marker.slice(7)))
                            mqttTemplateError(
                                'commandTemplate',
                                path,
                                `未定义固有属性：${marker.slice(7)}`
                            );
                    }
                );
                const references = mqttCommandReferences(
                    config.commandTemplate,
                    new Set(config.points.map((point) => point.name))
                );
                namedTemplate ||= references.size > 0;
                if (references.size && !config.commandTopic)
                    issue(['commandTopic'], '点位指令模板需要指令 Topic');
            } catch (error) {
                issue(['commandTemplate'], (error as Error).message);
            }
        }
        const names = new Set<string>();
        const commandIds = new Set<string>();
        const commandNames = new Set<string>();
        const commandPoints = new Set<string>();
        if (config.commands !== undefined && (config.commandTopic || config.commandTemplate))
            issue(['commands'], '控制消息列表不能与旧版单条控制配置同时使用');
        config.commands?.forEach((command, index) => {
            namedTemplate = true;
            if (format !== 'json') issue(['commands', index], '多条控制消息仅用于 JSON');
            if (commandIds.has(command.id) || commandNames.has(command.name))
                issue(['commands', index], '控制消息标识和名称必须唯一');
            commandIds.add(command.id);
            commandNames.add(command.name);
            try {
                const template = parseMqttTemplate(command.template, 'commandTemplate');
                visitMqttTemplate(template, (marker) => {
                    if (
                        marker.startsWith('$param:') &&
                        (!marker.slice(7).trim() ||
                            marker.slice(7) !== marker.slice(7).trim() ||
                            new TextEncoder().encode(marker.slice(7)).length > 100)
                    )
                        throw new Error('固有属性名须为 1–100 字节且不能有首尾空格');
                    if (
                        marker.startsWith('$param:') &&
                        !config.parameters?.some((property) => property.name === marker.slice(7))
                    )
                        throw new Error(`未定义固有属性：${marker.slice(7)}`);
                });
                if (command.response) {
                    const valueAt = (path: string): unknown => {
                        const parts = path.startsWith('/')
                            ? path
                                  .slice(1)
                                  .split('/')
                                  .map((part) => part.replace(/~1/g, '/').replace(/~0/g, '~'))
                            : [path];
                        return parts.reduce<unknown>(
                            (value, part) =>
                                value && typeof value === 'object'
                                    ? (value as Record<string, unknown>)[part]
                                    : undefined,
                            template
                        );
                    };
                    if (
                        !command.response.matchFields.some((field) => {
                            const marker = valueAt(field);
                            return (
                                typeof marker === 'string' &&
                                marker.startsWith('$point:') &&
                                config.points.some(
                                    (point) =>
                                        point.name === marker.slice(7) &&
                                        command.requiredPointIds.includes(point.id)
                                )
                            );
                        })
                    )
                        throw new Error('回执关联字段须包含用户定义的必填控制属性路径');
                    if (
                        new Set(command.response.matchFields).size !==
                            command.response.matchFields.length ||
                        command.response.matchFields.some(
                            (field) => !field || valueAt(field) === undefined
                        )
                    )
                        throw new Error('回执关联字段无效、重复或不在指令中');
                }
                const referenced = mqttCommandPoints(
                    command.template,
                    config.points,
                    command.topic
                );
                if (!referenced.length) throw new Error('控制消息至少需要一个点位占位符');
                referenced.forEach((point) => {
                    commandPoints.add(point.id);
                    if (!point.writable) throw new Error(`控制消息引用不可写点位：${point.name}`);
                });
                if (
                    new Set(command.requiredPointIds).size !== command.requiredPointIds.length ||
                    command.requiredPointIds.some(
                        (id) => !referenced.some((point) => point.id === id)
                    )
                )
                    throw new Error('必填控制点必须属于当前消息且不能重复');
                const mandatoryNames = mqttCommandTopicReferences(
                    command.topic,
                    new Set(config.points.map((point) => point.name))
                );
                const scanArray = (value: MqttJson): void => {
                    if (Array.isArray(value)) {
                        value.forEach((child) => {
                            if (typeof child === 'string' && child.startsWith('$point:'))
                                mandatoryNames.add(child.slice(7));
                            scanArray(child);
                        });
                    } else if (value && typeof value === 'object')
                        Object.values(value).forEach(scanArray);
                };
                scanArray(parseMqttTemplate(command.template, 'commandTemplate'));
                referenced.forEach((point) => {
                    if (
                        mandatoryNames.has(point.name) &&
                        !command.requiredPointIds.includes(point.id)
                    )
                        throw new Error(`Topic 或数组中的属性必须设为必填：${point.name}`);
                });
            } catch (error) {
                issue(['commands', index], (error as Error).message);
            }
        });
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

function mqttCanonicalField(field: string): string {
    if (!field.startsWith('/')) return mqttPointer([field]);
    if (/~(?![01])/.test(field) || field.split('/').length > 33)
        throw new Error(`字段路径无效：${field}`);
    return field;
}

// 旧配置的时间选择器已经确定字段位置；只替换该 token，保留其他 JSON 原文。
function mqttRestoreTimeMarker(template: string, field: string): string {
    const path = mqttCanonicalField(field);
    const spans = new Map<string, [number, number]>();
    const root = parseJson(template, (parts, start, end) => {
        spans.set(parts.length ? mqttPointer(parts) : '', [start, end]);
    });
    const parts = path
        .slice(1)
        .split('/')
        .map((part) => part.replace(/~1/g, '/').replace(/~0/g, '~'));
    let current = root;
    for (let index = 0; index < parts.length; index++) {
        const part = parts[index];
        if (!current || typeof current !== 'object')
            throw new Error(`时间字段 ${field} 与现有模板结构冲突`);
        if (!Object.hasOwn(current, part)) {
            if (
                Array.isArray(current) ||
                parts.slice(index).some((key) => /^(0|[1-9]\d*)$/.test(key))
            )
                throw new Error(`时间字段 ${field} 无法安全恢复`);
            let value = JSON.stringify('$time');
            for (let next = parts.length - 1; next > index; next--)
                value = `{${JSON.stringify(parts[next])}:${value}}`;
            const parent = index ? mqttPointer(parts.slice(0, index)) : '';
            const span = spans.get(parent);
            if (!span) throw new Error(`时间字段 ${field} 无法安全恢复`);
            const end = span[1] - 1;
            return formatJson(
                `${template.slice(0, end)}${Object.keys(current).length ? ',' : ''}${JSON.stringify(part)}:${value}${template.slice(end)}`
            );
        }
        current = (current as Record<string, MqttJson>)[part];
    }
    if (
        (typeof current === 'object' && current !== null) ||
        (typeof current === 'string' && current.startsWith('$') && current !== '$time')
    )
        throw new Error(`时间字段 ${field} 与现有模板映射冲突`);
    const span = spans.get(path);
    if (!span) throw new Error(`时间字段 ${field} 无法安全恢复`);
    return template.slice(0, span[0]) + JSON.stringify('$time') + template.slice(span[1]);
}

function compileMqttReport(draft: MqttTemplateDraft): MqttConfig {
    const identifier = draft.parameters?.find(
        (property) => property.name === draft.identityProperty
    );
    if (identifier?.dataType !== 'STRING')
        throw new Error('请选择文本类型的固有属性作为设备标识符');
    const report = mqttReportMappings(
        draft.reportTemplate,
        draft.identityProperty,
        new Set(draft.parameters?.map((property) => property.name))
    );
    const timeSource = draft.timeSource ?? (report.timeField ? 'payload' : 'received');
    const timeField = mqttTimeField(timeSource, report.timeField);
    const attributeNames = new Set(draft.points.map((point) => point.name));
    for (const name of report.points.keys()) {
        if (!attributeNames.has(name)) throw new Error(`reportTemplate: 请先定义属性：${name}`);
    }
    const levels = draft.topic.split('/');
    const identityMarker = `{param:${draft.identityProperty}}`;
    const markers = levels.filter((level) => level === identityMarker).length;
    if (
        markers > 1 ||
        levels.some((level) => level.includes(identityMarker) && level !== identityMarker)
    )
        throw new Error('topic: 设备标识固有属性须独占一层且只能出现一次');
    if (/[+#]/.test(draft.topic) && !report.deviceCodeField && !markers)
        throw new Error('topic: 通配 Topic 须在上报模板或 Topic 中引用所选设备标识固有属性');
    const commandTopic = draft.commandTopic?.trim() ? draft.commandTopic : undefined;
    const commandTemplate = draft.commandTemplate?.trim() ? draft.commandTemplate : undefined;
    if (!!commandTopic !== !!commandTemplate)
        throw new Error('commandTopic/commandTemplate: 指令 Topic 和指令模板须同时填写或同时清空');
    const references = commandTemplate
        ? mqttCommandReferences(commandTemplate, attributeNames)
        : new Set<string>();
    draft.commands?.forEach((command) => {
        mqttCommandPoints(command.template, draft.points, command.topic).forEach((point) => {
            references.add(point.name);
        });
    });
    if (commandTopic) {
        const commandMarkers = commandTopic.split('/').filter((level) => level === identityMarker);
        if (
            commandMarkers.length > 1 ||
            commandTopic
                .split('/')
                .some((level) => level.includes(identityMarker) && level !== identityMarker)
        )
            throw new Error('commandTopic: 设备标识固有属性须独占一层且只能出现一次');
    }
    const byName = new Map<string, MqttPoint>();
    draft.points.forEach((point, index) => {
        if (byName.has(point.name))
            throw new Error(`points/${index}/name: 点位名称必须唯一：${point.name}`);
        byName.set(point.name, point);
    });
    if (!draft.points.length) throw new Error('请先定义至少一个属性');
    const points = draft.points.map(
        (point) =>
            ({
                ...point,
                group: normalizeGroupName(point.group) || undefined,
                field: report.points.get(point.name) ?? '',
                writable: references.has(point.name),
            }) satisfies MqttPoint
    );
    const result = mqttConfigSchema.safeParse({
        ...(draft.derivedPoints ? { derivedPoints: draft.derivedPoints } : {}),
        ...(draft.pointOrder ? { pointOrder: draft.pointOrder } : {}),
        ...(draft.pointVisibility ? { pointVisibility: draft.pointVisibility } : {}),
        ...(draft.parameters !== undefined ? { parameters: draft.parameters } : {}),
        identityProperty: draft.identityProperty,
        topic: draft.topic,
        storagePolicy: draft.storagePolicy,
        ...(draft.storageIntervalSeconds !== undefined
            ? { storageIntervalSeconds: draft.storageIntervalSeconds }
            : {}),
        qos: draft.qos,
        payloadFormat: 'json',
        identitySource: markers ? 'bound' : report.deviceCodeField ? 'payload' : 'bound',
        topicDeviceSegment: 0,
        recordsPath: '',
        deviceCodeField: report.deviceCodeField ?? '',
        timeField,
        timeSource,
        ...(draft.timeFormat ? { timeFormat: draft.timeFormat } : {}),
        commandTopic: commandTopic ?? '',
        commandTemplate: commandTemplate ?? '',
        ...(draft.commands !== undefined ? { commands: draft.commands } : {}),
        reportTemplate: draft.reportTemplate,
        points,
    });
    if (!result.success) {
        const issue = result.error.issues[0];
        throw new Error(`${issue.path.join('/') || 'config'}: ${issue.message}`);
    }
    return result.data;
}

export function compileMqttTemplate(draft: MqttTemplateDraft): MqttConfig {
    if (draft.reports === undefined) return compileMqttReport(draft);
    const reports = draft.reports;
    if (!reports.length || reports.length > 32) throw new Error('请配置 1–32 条上报消息');
    const ids = new Set<string>(),
        names = new Set<string>(),
        topics = new Set<string>();
    const compiled = draft.reports.map((report, index) => {
        if (
            !z.uuid().safeParse(report.id).success ||
            ids.has(report.id) ||
            !report.name.trim() ||
            report.name.length > 100 ||
            names.has(report.name.trim()) ||
            topics.has(report.topic)
        )
            throw new Error(`上报消息 ${index + 1} 的标识、名称和 Topic 必须有效且唯一`);
        const overlaps = (left: string, right: string): boolean => {
            const a = left.split('/'),
                b = right.split('/');
            for (let i = 0; i < a.length && i < b.length; i++) {
                if (a[i] === '#' || b[i] === '#') return true;
                if (
                    a[i] !== b[i] &&
                    a[i] !== '+' &&
                    !a[i].startsWith('{param:') &&
                    b[i] !== '+' &&
                    !b[i].startsWith('{param:')
                )
                    return false;
            }
            if (a.length === b.length) return true;
            return a.length < b.length ? b[a.length] === '#' : a[b.length] === '#';
        };
        if ([...topics].some((topic) => overlaps(topic, report.topic)))
            throw new Error(`上报消息 ${index + 1} 的 Topic 与其他消息交叉匹配`);
        ids.add(report.id);
        names.add(report.name.trim());
        topics.add(report.topic);
        try {
            const config = compileMqttReport({
                ...draft,
                reports: undefined,
                ...report,
                timeSource: report.timeSource,
                timeFormat: report.timeFormat,
            });
            if (!config.points.some((point) => point.field))
                throw new Error('每条上报消息至少绑定一个属性');
            return config;
        } catch (error) {
            throw new Error(
                `上报消息 ${index + 1}：${error instanceof Error ? error.message : '配置无效'}`,
                { cause: error }
            );
        }
    });
    return {
        ...compiled[0],
        reports: compiled.map((config, index) => ({
            id: reports[index].id,
            name: reports[index].name.trim(),
            topic: config.topic,
            reportTemplate: reports[index].reportTemplate,
            qos: config.qos,
            pointFields: config.points
                .filter((point) => point.field)
                .map((point) => ({ pointId: point.id, field: point.field })),
            deviceCodeField: config.deviceCodeField,
            identitySource: config.identitySource,
            topicDeviceSegment: config.topicDeviceSegment,
            timeField: config.timeField,
            timeSource: config.timeSource,
            timeFormat: config.timeFormat,
        })),
    };
}

export function mqttTemplateDraft(config: MqttConfig): MqttTemplateDraft {
    if (config.reports) {
        const reports = config.reports.map((report) => {
            const single = mqttTemplateDraft({
                ...config,
                reports: undefined,
                ...report,
                timeField: report.timeField ?? '',
                timeSource: report.timeSource,
                timeFormat: report.timeFormat,
                deviceCodeField: report.deviceCodeField ?? '',
                identitySource: report.identitySource,
                topicDeviceSegment: report.topicDeviceSegment,
                points: config.points.map((point) => ({
                    ...point,
                    field:
                        report.pointFields.find((field) => field.pointId === point.id)?.field ?? '',
                })),
            });
            return {
                id: report.id,
                name: report.name,
                topic: single.topic,
                reportTemplate: single.reportTemplate,
                qos: single.qos,
                timeFormat: single.timeFormat,
                timeSource: single.timeSource,
            };
        });
        if (!reports.length) throw new Error('上报消息不能为空');
        return { ...config, ...reports[0], reports, reportTemplate: reports[0].reportTemplate };
    }

    const unsupported = (reason: string): never => {
        throw new Error(
            `此 MQTT 配置无法使用 JSON 模板编辑：${reason}；请通过原配置/API 保留并处理，不能自动丢弃映射`
        );
    };
    if ((config.payloadFormat ?? 'json') !== 'json') unsupported('文本和二进制格式不受支持');
    if (config.recordsPath) unsupported('recordsPath 批量记录路径不受单记录模板支持');
    let topic = config.topic;
    const identity = config.identitySource ?? (config.deviceCodeField ? 'payload' : 'bound');
    if (identity === 'topic') {
        const levels = topic.split('/');
        const segment = config.topicDeviceSegment ?? 1;
        if (levels[segment] !== '+' || config.deviceCodeField)
            unsupported('Topic 设备层不是明确的 +，或同时配置了负载设备字段');
        levels[segment] = `{param:${config.identityProperty}}`;
        topic = levels.join('/');
    }
    let reportTemplate = config.reportTemplate;
    if (reportTemplate === undefined) {
        const root: { [key: string]: MqttJson } = Object.create(null);
        const insert = (field: string, marker: MqttJson) => {
            const path = mqttCanonicalField(field);
            const parts = path
                .slice(1)
                .split('/')
                .map((part) => part.replace(/~1/g, '/').replace(/~0/g, '~'));
            if (parts.some((part) => /^(0|[1-9]\d*)$/.test(part)))
                unsupported(`字段 ${field} 无法区分数组下标与数字对象键`);
            let object = root;
            parts.forEach((part, index) => {
                if (index === parts.length - 1) {
                    if (Object.hasOwn(object, part)) unsupported(`字段 ${field} 与其他字段重叠`);
                    object[part] = marker;
                } else {
                    if (!Object.hasOwn(object, part)) object[part] = Object.create(null);
                    const child = object[part];
                    if (!child || typeof child !== 'object' || Array.isArray(child))
                        unsupported(`字段 ${field} 与其他字段重叠`);
                    object = child as { [key: string]: MqttJson };
                }
            });
        };
        if (config.deviceCodeField)
            insert(config.deviceCodeField, `$param:${config.identityProperty}`);
        if (
            config.timeField &&
            !config.points.some(
                (point) =>
                    point.field &&
                    mqttCanonicalField(point.field) === mqttCanonicalField(config.timeField ?? '')
            )
        )
            insert(config.timeField, '$time');
        config.points.forEach((point) => {
            if (point.field) insert(point.field, `$point:${point.name}`);
        });
        reportTemplate = JSON.stringify(root, null, 2);
    }
    if (config.timeSource === undefined && config.timeField) {
        try {
            const mapping = mqttReportMappings(
                reportTemplate,
                config.identityProperty,
                new Set(config.parameters?.map((property) => property.name))
            );
            if (!mapping.timeField)
                reportTemplate = mqttRestoreTimeMarker(reportTemplate, config.timeField);
        } catch (error) {
            return unsupported((error as Error).message);
        }
    }
    const timeMapping = mqttReportMappings(
        reportTemplate,
        config.identityProperty,
        new Set(config.parameters?.map((property) => property.name))
    );
    const draft: MqttTemplateDraft = {
        ...(config.parameters !== undefined
            ? { parameters: config.parameters.map((parameter) => ({ ...parameter })) }
            : {}),
        topic,
        identityProperty: config.identityProperty,
        timeSource:
            config.timeSource ??
            (config.timeField || timeMapping.timeField ? 'payload' : 'received'),
        ...(config.derivedPoints ? { derivedPoints: config.derivedPoints } : {}),
        ...(config.pointOrder ? { pointOrder: config.pointOrder } : {}),
        ...(config.pointVisibility ? { pointVisibility: config.pointVisibility } : {}),
        reportTemplate,
        qos: config.qos,
        storagePolicy: config.storagePolicy,
        ...(config.storageIntervalSeconds !== undefined
            ? { storageIntervalSeconds: config.storageIntervalSeconds }
            : {}),
        ...(config.timeFormat ? { timeFormat: config.timeFormat } : {}),
        ...(config.commandTopic ? { commandTopic: config.commandTopic } : {}),
        ...(config.commandTemplate ? { commandTemplate: config.commandTemplate } : {}),
        ...(config.commands !== undefined
            ? {
                  commands: config.commands.map((command) => ({
                      ...command,
                      requiredPointIds: [...command.requiredPointIds],
                  })),
              }
            : {}),
        points: config.points.map((point) => ({
            ...point,
            ...(point.enumValues
                ? { enumValues: point.enumValues.map((value) => ({ ...value })) }
                : {}),
        })),
    };
    let compiled: MqttConfig;
    try {
        compiled = compileMqttTemplate(draft);
    } catch (error) {
        return unsupported((error as Error).message);
    }
    const expectedIdentity = identity === 'topic' ? 'bound' : identity;
    if (
        compiled.identitySource !== expectedIdentity ||
        compiled.deviceCodeField !==
            (config.deviceCodeField ? mqttCanonicalField(config.deviceCodeField) : '') ||
        compiled.timeField !==
            (config.timeField
                ? mqttCanonicalField(config.timeField)
                : (timeMapping.timeField ?? ''))
    )
        unsupported('上报模板与现有设备标识或时间字段不一致');
    if (
        compiled.points.length !== config.points.length ||
        config.points.some((point) => {
            const next = compiled.points.find((item) => item.id === point.id);
            return (
                !next ||
                next.name !== point.name ||
                next.field !== (point.field ? mqttCanonicalField(point.field) : '') ||
                !!next.writable !== !!point.writable
            );
        })
    )
        unsupported('模板与现有点位映射或可写状态不一致');
    return draft;
}
