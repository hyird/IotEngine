import request from '@/lib/http';
import {
    accessIdSchema,
    deviceOptionSchema,
    keyItemSchema,
    keySaveSchema,
    keySecretSchema,
    logPageSchema,
    logQuerySchema,
    mqttItemSchema,
    mqttSaveSchema,
    webhookItemSchema,
    webhookSaveSchema,
} from './open_access.schema';
import type { Access } from './open_access.types';

export const getDevices = async (signal?: AbortSignal) =>
    deviceOptionSchema
        .array()
        .parse(await request.get<unknown>('/v1/open-access/devices/options', { signal }));
export const getKeys = async (signal?: AbortSignal) =>
    keyItemSchema.array().parse(await request.get<unknown>('/v1/open-access/keys', { signal }));
export const createKey = async (data: Access.KeySaveDto) =>
    keySecretSchema.parse(
        await request.post<unknown>('/v1/open-access/keys', keySaveSchema.parse(data))
    );
export const updateKey = (id: string, data: Access.KeySaveDto) =>
    request.put<void>(
        `/v1/open-access/keys/${accessIdSchema.parse(id)}`,
        keySaveSchema.parse(data)
    );
export const rotateKey = async (id: string) =>
    keySecretSchema.parse(
        await request.post<unknown>(`/v1/open-access/keys/${accessIdSchema.parse(id)}/rotate`)
    );
export const deleteKey = (id: string) =>
    request.delete<void>(`/v1/open-access/keys/${accessIdSchema.parse(id)}`);
export const getWebhooks = async (accessKeyId?: string, signal?: AbortSignal) =>
    webhookItemSchema.array().parse(
        await request.get<unknown>('/v1/open-access/webhooks', {
            params: accessKeyId ? { accessKeyId: accessIdSchema.parse(accessKeyId) } : {},
            signal,
        })
    );
export const createWebhook = (data: Access.WebhookSaveDto) =>
    request.post<void>('/v1/open-access/webhooks', webhookSaveSchema.parse(data));
export const updateWebhook = (id: string, data: Access.WebhookSaveDto) =>
    request.put<void>(
        `/v1/open-access/webhooks/${accessIdSchema.parse(id)}`,
        webhookSaveSchema.parse(data)
    );
export const deleteWebhook = (id: string) =>
    request.delete<void>(`/v1/open-access/webhooks/${accessIdSchema.parse(id)}`);
export const getLogs = async (query: Access.LogQuery, signal?: AbortSignal) =>
    logPageSchema.parse(
        await request.get<unknown>('/v1/open-access/logs', {
            params: logQuerySchema.parse(query),
            signal,
        })
    );

export const getMqtt = async (signal?: AbortSignal) =>
    mqttItemSchema
        .array()
        .parse(await request.get<unknown>('/v1/open-access/mqtt-configs', { signal }));
export const createMqtt = (data: Access.MqttSaveDto) =>
    request.post<void>('/v1/open-access/mqtt-configs', mqttSaveSchema.parse(data));
export const updateMqtt = (id: string, data: Access.MqttSaveDto) =>
    request.put<void>(
        `/v1/open-access/mqtt-configs/${accessIdSchema.parse(id)}`,
        mqttSaveSchema.parse(data)
    );
export const deleteMqtt = (id: string) =>
    request.delete<void>(`/v1/open-access/mqtt-configs/${accessIdSchema.parse(id)}`);
