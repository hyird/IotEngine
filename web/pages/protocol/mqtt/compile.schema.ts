import { z } from 'zod';
import { normalizeGroupName } from '@/utils/group_key';
import type { MqttConfig, MqttPoint } from '../protocol.types';
import { commandReferences, mqttCommandReferences } from './command.schema';
import type { MqttTemplateDraft } from './editor.types';
import { mqttConfigSchema } from './mqtt.schema';
import { mqttReportMappings, mqttTimeField } from './report.schema';
import { parseMqttTemplate } from './template.schema';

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
        ? mqttCommandReferences(
              parseMqttTemplate(commandTemplate, 'commandTemplate'),
              attributeNames
          )
        : new Set<string>();
    for (const command of draft.commands ?? []) {
        const { references: names } = commandReferences(
            parseMqttTemplate(command.template, 'commandTemplate'),
            command.topic,
            attributeNames
        );
        for (const name of names) references.add(name);
    }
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
    if (attributeNames.size !== draft.points.length) {
        const uniqueNames = new Set<string>();
        draft.points.forEach((point, index) => {
            if (uniqueNames.has(point.name))
                throw new Error(`points/${index}/name: 点位名称必须唯一：${point.name}`);
            uniqueNames.add(point.name);
        });
    }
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
        for (const topic of topics)
            if (overlaps(topic, report.topic))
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
