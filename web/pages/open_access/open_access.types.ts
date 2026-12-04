import type { z } from 'zod';
import type {
    deviceOptionSchema,
    keyItemSchema,
    keySaveSchema,
    keySecretSchema,
    logItemSchema,
    logQuerySchema,
    mqttItemSchema,
    mqttSaveSchema,
    openScopeSchema,
    openStatusSchema,
    webhookEventSchema,
    webhookItemSchema,
    webhookSaveSchema,
} from './open_access.schema';

export namespace Access {
    export type Status = z.infer<typeof openStatusSchema>;
    export type Scope = z.infer<typeof openScopeSchema>;
    export type EventType = z.infer<typeof webhookEventSchema>;
    export type DeviceOption = z.infer<typeof deviceOptionSchema>;
    export type KeyItem = z.infer<typeof keyItemSchema>;
    export type KeySecret = z.infer<typeof keySecretSchema>;
    export type KeySaveDto = z.infer<typeof keySaveSchema>;
    export type WebhookItem = z.infer<typeof webhookItemSchema>;
    export type WebhookSaveDto = z.infer<typeof webhookSaveSchema>;
    export type MqttSaveDto = z.infer<typeof mqttSaveSchema>;
    export type MqttItem = z.infer<typeof mqttItemSchema>;
    export type LogItem = z.infer<typeof logItemSchema>;
    export type LogQuery = z.infer<typeof logQuerySchema>;
}
