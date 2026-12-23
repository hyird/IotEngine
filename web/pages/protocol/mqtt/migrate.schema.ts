import { formatJson, type JsonValue, parseJson } from '@/utils/json';
import { compileMqttTemplate } from './compile.schema';
import type { MqttTemplateDraft } from './editor.types';
import type { MqttConfig, MqttReportMessage } from './mqtt.types';
import { mqttReportMappings, mqttStoredQos } from './report.schema';
import { mqttCanonicalField, mqttPointer } from './template.schema';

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
        current = (current as Record<string, JsonValue>)[part];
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

type StoredReport<T> = Omit<T, 'qos'> & { qos?: 0 | MqttReportMessage['qos'] };
type StoredMqttConfig = StoredReport<Omit<MqttConfig, 'reports'>> & {
    reports?: StoredReport<MqttReportMessage>[];
};

export function mqttTemplateDraft(config: StoredMqttConfig): MqttTemplateDraft {
    if (config.reports) {
        const reports = config.reports.map((report) => {
            const single = mqttTemplateDraft({
                ...config,
                reports: undefined,
                ...report,
                qos: report.qos,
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
        const root: { [key: string]: JsonValue } = Object.create(null);
        const insert = (field: string, marker: JsonValue) => {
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
                    object = child as { [key: string]: JsonValue };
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
        qos: mqttStoredQos(config.qos),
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
