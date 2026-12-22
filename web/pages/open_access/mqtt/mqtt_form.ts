import type { Access } from '../open_access.types';

export type MqttFormValues = Access.MqttSaveDto & { clearPassword?: boolean };

export function mqttPayload(values: MqttFormValues): Access.MqttSaveDto {
    const { clearPassword, ...fields } = values;
    return {
        ...fields,
        username: fields.username || null,
        password: clearPassword ? null : fields.password || undefined,
    };
}
