import { toast } from '@heroui/react/toast';
import type { InternalNamePath } from '@rc-component/form';
import { type ZodType, z } from 'zod';
import type { FormInstance } from '@/components/ui/form';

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

export function validateForm<T>(
    form: FormInstance,
    schema: ZodType<T>,
    values: unknown,
    mapPath?: (path: InternalNamePath, message: string) => InternalNamePath
): T | null {
    const result = schema.safeParse(values);
    const registered = form.getFieldsError();
    if (result.success) {
        const stale = registered.filter((field) => field.errors.length);
        if (stale.length) form.setFields(stale.map(({ name }) => ({ name, errors: [] })));
        return result.data;
    }

    const names = new Set(registered.map(({ name }) => JSON.stringify(name)));
    const changes = new Map<string, { name: InternalNamePath; errors: string[] }>();
    let rootMessage: string | undefined;
    for (const issue of result.error.issues) {
        const path = issue.path.filter(
            (segment): segment is string | number =>
                typeof segment === 'string' || typeof segment === 'number'
        );
        let name = mapPath ? mapPath(path, issue.message) : path;
        // A multi-select or structured editor can own several nested schema values.
        let key = JSON.stringify(name);
        while (name.length && !names.has(key)) {
            name = name.slice(0, -1);
            key = JSON.stringify(name);
        }
        if (!name.length) {
            rootMessage ??= issue.message;
            continue;
        }
        const existing = changes.get(key);
        if (existing) existing.errors.push(issue.message);
        else changes.set(key, { name, errors: [issue.message] });
    }

    const firstError = changes.values().next().value;
    for (const { name, errors } of registered) {
        if (!errors.length) continue;
        const key = JSON.stringify(name);
        if (!changes.has(key)) changes.set(key, { name, errors: [] });
    }
    if (changes.size) form.setFields([...changes.values()]);
    if (firstError) form.focusField(firstError.name);
    if (rootMessage) toast.danger(rootMessage);
    return null;
}
