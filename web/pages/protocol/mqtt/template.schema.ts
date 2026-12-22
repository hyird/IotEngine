import { formatJson, type JsonValue as MqttJson, parseJson } from '@/utils/json';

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

export const mqttPointer = (parts: readonly string[]) =>
    `/${parts.map((part) => part.replace(/~/g, '~0').replace(/\//g, '~1')).join('/')}`;

export const mqttTemplateError = (
    template: string,
    path: string,
    message: string,
    offset = 0
): never => {
    throw Object.assign(new Error(`${template}${path || '（根对象）'}: ${message}`), { offset });
};

export function parseMqttTemplate(text: string, template: string): { [key: string]: MqttJson } {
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

export function visitMqttTemplate(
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

export function mqttPointPlaceholder(
    value: string,
    template: string,
    path: string
): string | undefined {
    if (!value.startsWith('$point:')) return undefined;
    const name = value.slice('$point:'.length);
    if (!name || name !== name.trim() || name.length > 100)
        mqttTemplateError(template, path, '点位占位符名称须为 1–100 个字符且不能有首尾空格');
    return name;
}

export function mqttCanonicalField(field: string): string {
    if (!field.startsWith('/')) return mqttPointer([field]);
    if (/~(?![01])/.test(field) || field.split('/').length > 33)
        throw new Error(`字段路径无效：${field}`);
    return field;
}
