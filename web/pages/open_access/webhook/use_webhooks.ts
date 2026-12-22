import { useState } from 'react';
import { validateForm } from '@/utils/validation';
import { useAccessEditor } from '../form/use_access_editor';
import { webhookSaveSchema } from '../open_access.schema';
import type { Access } from '../open_access.types';
import {
    useOpenWebhooks,
    useWebhookCreate,
    useWebhookDelete,
    useWebhookUpdate,
} from './webhook.service';

const EMPTY_WEBHOOKS: Access.WebhookItem[] = [];

interface WebhookHeaderFormItem {
    key: string;
    value: string;
}
interface WebhookFormValues {
    accessKeyId: string;
    name: string;
    url: string;
    status: Access.Status;
    timeoutSeconds: number;
    skipTlsVerify: boolean;
    eventTypes: Access.EventType[];
    secret?: string;
    headers?: WebhookHeaderFormItem[];
}

export function useWebhooks(active: boolean, accessKeys: Access.KeyItem[]) {
    const [keyword, setKeyword] = useState('');
    const editor = useAccessEditor<Access.WebhookItem, WebhookFormValues>((editing) =>
        editing
            ? {
                  accessKeyId: editing.accessKeyId,
                  name: editing.name,
                  url: editing.url,
                  status: editing.status,
                  eventTypes: editing.eventTypes,
                  timeoutSeconds: editing.timeoutSeconds,
                  skipTlsVerify: editing.skipTlsVerify,
                  secret: '',
                  headers: Object.entries(editing.headers).map(([key, value]) => ({ key, value })),
              }
            : {
                  accessKeyId: accessKeys.length === 1 ? accessKeys[0]?.id : undefined,
                  status: 'enabled',
                  timeoutSeconds: 5,
                  skipTlsVerify: false,
                  eventTypes: ['device.data.reported'],
                  headers: [],
              }
    );
    const query = useOpenWebhooks(undefined, { enabled: active || editor.open });
    const webhookCreate = useWebhookCreate();
    const webhookUpdate = useWebhookUpdate();
    const webhookDelete = useWebhookDelete();
    function onFinish(values: WebhookFormValues) {
        const headers = Object.fromEntries(
            (values.headers ?? [])
                .map((item) => ({ key: item.key.trim(), value: item.value.trim() }))
                .filter((item) => item.key.length > 0)
                .map((item) => [item.key, item.value])
        );
        const secret = values.secret?.trim();
        const payload: Access.WebhookSaveDto = {
            accessKeyId: values.accessKeyId,
            name: values.name,
            url: values.url,
            status: values.status,
            timeoutSeconds: values.timeoutSeconds,
            skipTlsVerify: values.skipTlsVerify,
            headers,
            eventTypes: values.eventTypes,
            secret: secret || undefined,
        };
        const validated = validateForm(editor.form, webhookSaveSchema, payload, (path) => {
            if (path[0] !== 'headers' || typeof path[1] !== 'string') return path;
            const index = values.headers?.findIndex((item) => item.key.trim() === path[1]) ?? -1;
            if (index < 0) return path;
            return ['headers', index, /[\r\n]/.test(headers[path[1]]) ? 'value' : 'key'];
        });
        if (!validated) return;
        const options = { onSuccess: editor.close };
        if (editor.editing)
            webhookUpdate.mutate({ id: editor.editing.id, data: validated }, options);
        else webhookCreate.mutate(validated, options);
    }
    return {
        query,
        items: query.data ?? EMPTY_WEBHOOKS,
        keyword,
        setKeyword,
        editor: { ...editor, saving: webhookCreate.isPending || webhookUpdate.isPending, onFinish },
        onDelete: webhookDelete.mutateAsync,
    };
}
