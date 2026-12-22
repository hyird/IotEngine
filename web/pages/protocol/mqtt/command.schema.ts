import type { JsonValue as MqttJson } from '@/utils/json';
import type { MqttConfig, MqttPoint } from '../protocol.types';
import {
    mqttPointPlaceholder,
    mqttTemplateError,
    parseMqttTemplate,
    visitMqttTemplate,
} from './template.schema';

export function mqttCommandReferences(value: MqttJson, names: ReadonlySet<string>) {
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

/** 直接作为数组成员的占位符不可省略；对象成员仍可为选填。 */
function collectArrayPoints(value: MqttJson, names: Set<string>): void {
    if (Array.isArray(value)) {
        for (const child of value) {
            if (typeof child === 'string' && child.startsWith('$point:')) names.add(child.slice(7));
            else collectArrayPoints(child, names);
        }
    } else if (value && typeof value === 'object') {
        for (const child of Object.values(value)) collectArrayPoints(child, names);
    }
}

export function legacyRequiredPointIds(template: string, points: readonly MqttPoint[]) {
    const names = new Set<string>();
    collectArrayPoints(parseMqttTemplate(template, 'commandTemplate'), names);
    const ids = new Map(points.map((point) => [point.name, point.id]));
    const required: string[] = [];
    for (const name of names) {
        const id = ids.get(name);
        if (id) required.push(id);
    }
    return required;
}

export function commandReferences(
    template: MqttJson,
    topic: string,
    pointNames: ReadonlySet<string>
) {
    const references = mqttCommandReferences(template, pointNames);
    const mandatory = mqttCommandTopicReferences(topic, pointNames);
    for (const name of mandatory) references.add(name);
    return { references, mandatory };
}
export function mqttCommandPoints(
    template: string,
    points: readonly MqttPoint[],
    topic = ''
): MqttPoint[] {
    const { references } = commandReferences(
        parseMqttTemplate(template, 'commandTemplate'),
        topic,
        new Set(points.map((point) => point.name))
    );
    return points.filter((point) => references.has(point.name));
}
export function validateMqttCommands(
    config: MqttConfig,
    parameterNames: ReadonlySet<string>,
    issue: (path: (string | number)[], message: string) => void
) {
    const format = config.payloadFormat ?? 'json';
    const pointNames = new Set(config.points.map((point) => point.name));
    let namedTemplate = config.reportTemplate !== undefined;
    if (config.commandTemplate) {
        if (format !== 'json') issue(['commandTemplate'], '指令模板仅用于 JSON');
        try {
            const template = parseMqttTemplate(config.commandTemplate, 'commandTemplate');
            visitMqttTemplate(template, (marker, path) => {
                if (marker.startsWith('$param:') && !parameterNames.has(marker.slice(7)))
                    mqttTemplateError(
                        'commandTemplate',
                        path,
                        `未定义固有属性：${marker.slice(7)}`
                    );
            });
            const references = mqttCommandReferences(template, pointNames);
            namedTemplate ||= references.size > 0;
            if (references.size && !config.commandTopic)
                issue(['commandTopic'], '点位指令模板需要指令 Topic');
        } catch (error) {
            issue(['commandTemplate'], (error as Error).message);
        }
    }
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
                if (marker.startsWith('$param:') && !parameterNames.has(marker.slice(7)))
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
            const { references, mandatory: mandatoryNames } = commandReferences(
                template,
                command.topic,
                pointNames
            );
            const referenced = config.points.filter((point) => references.has(point.name));
            if (!referenced.length) throw new Error('控制消息至少需要一个点位占位符');
            referenced.forEach((point) => {
                commandPoints.add(point.id);
                if (!point.writable) throw new Error(`控制消息引用不可写点位：${point.name}`);
            });
            if (
                new Set(command.requiredPointIds).size !== command.requiredPointIds.length ||
                command.requiredPointIds.some((id) => !referenced.some((point) => point.id === id))
            )
                throw new Error('必填控制点必须属于当前消息且不能重复');
            collectArrayPoints(template, mandatoryNames);
            referenced.forEach((point) => {
                if (mandatoryNames.has(point.name) && !command.requiredPointIds.includes(point.id))
                    throw new Error(`Topic 或数组中的属性必须设为必填：${point.name}`);
            });
        } catch (error) {
            issue(['commands', index], (error as Error).message);
        }
    });
    return { namedTemplate, commandPoints };
}
