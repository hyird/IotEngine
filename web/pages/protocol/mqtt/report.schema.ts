import {
    mqttCanonicalField,
    mqttPointPlaceholder,
    mqttTemplateError,
    parseMqttTemplate,
    visitMqttTemplate,
} from './template.schema';

// 仅在读取历史配置时升级，不能把新写入的 QoS 0 静默改为 1。
export function mqttStoredQos(qos: 0 | 1 | 2 | undefined) {
    return qos === 0 || qos === undefined ? 1 : qos;
}

export function mqttReportMappings(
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

export function mqttTimeField(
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
