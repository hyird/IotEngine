import type { FormInstance } from 'antd';
import type { NamePath } from 'antd/es/form/interface';
import { type ZodType, z } from 'zod';
import { getMessageInstance } from '@/providers/message_context_bridge';

const utf8Encoder = new TextEncoder();

export function utf8ByteLength(value: string): number {
    return utf8Encoder.encode(value).byteLength;
}

export function utf8MaxBytes(maxBytes: number, message: string) {
    return z.string().refine((value) => utf8ByteLength(value) <= maxBytes, { message });
}

export function uuidSchema(message = '必须是有效的 UUID') {
    return z.uuid({ error: message });
}

export function validateForm<T>(form: FormInstance, schema: ZodType<T>, values: unknown): T | null {
    const result = schema.safeParse(values);
    if (result.success) {
        return result.data;
    }

    const errors = new Map<string, { name: NamePath; messages: string[] }>();
    const rootMessages: string[] = [];
    for (const issue of result.error.issues) {
        const path = issue.path.filter(
            (segment): segment is string | number =>
                typeof segment === 'string' || typeof segment === 'number'
        );
        if (!path.length) {
            rootMessages.push(issue.message);
            continue;
        }
        const name: NamePath = path.length === 1 ? String(path[0]) : path;
        const key = typeof name === 'string' ? name : JSON.stringify(name);
        const existing = errors.get(key);
        if (existing) {
            existing.messages.push(issue.message);
        } else {
            errors.set(key, { name, messages: [issue.message] });
        }
    }

    const valueNames =
        typeof values === 'object' && values !== null
            ? Object.keys(values as Record<string, unknown>)
            : [];
    const fields: Array<{ name: NamePath; errors: string[] }> = [];
    for (const name of valueNames) {
        if (!errors.has(name)) {
            fields.push({ name, errors: [] });
        }
    }
    for (const entry of errors.values()) {
        fields.push({ name: entry.name, errors: entry.messages });
    }
    if (fields.length) {
        form.setFields(fields);
    }

    const firstError = errors.values().next().value;
    if (firstError) {
        form.scrollToField(firstError.name, { focus: true, block: 'nearest' });
    } else if (rootMessages.length) {
        getMessageInstance()?.error(rootMessages[0]);
    }

    return null;
}
