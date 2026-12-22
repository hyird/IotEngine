import { useState } from 'react';
import { validateForm } from '@/utils/validation';
import { useAccessEditor } from '../form/use_access_editor';
import { mqttSaveSchema } from '../open_access.schema';
import type { Access } from '../open_access.types';
import { useMqttCreate, useMqttDelete, useMqttUpdate, useOpenMqtt } from './mqtt.service';
import { type MqttFormValues, mqttPayload } from './mqtt_form';

const EMPTY_MQTT: Access.MqttItem[] = [];

export function useMqtt(active: boolean, accessKeys: Access.KeyItem[]) {
    const [keyword, setKeyword] = useState('');
    const editor = useAccessEditor<Access.MqttItem, MqttFormValues>((editing) =>
        editing
            ? { ...editing, password: '', clearPassword: false }
            : {
                  accessKeyId: accessKeys.length === 1 ? accessKeys[0]?.id : undefined,
                  status: 'enabled',
                  timeoutSeconds: 5,
                  eventTypes: [],
              }
    );
    const query = useOpenMqtt({ enabled: active || editor.open });
    const mqttCreate = useMqttCreate();
    const mqttUpdate = useMqttUpdate();
    const mqttDelete = useMqttDelete();
    function onFinish(values: MqttFormValues) {
        const data = validateForm(editor.form, mqttSaveSchema, mqttPayload(values));
        if (!data) return;
        const options = { onSuccess: editor.close };
        if (editor.editing) mqttUpdate.mutate({ id: editor.editing.id, data }, options);
        else mqttCreate.mutate(data, options);
    }
    return {
        query,
        items: query.data ?? EMPTY_MQTT,
        keyword,
        setKeyword,
        editor: { ...editor, saving: mqttCreate.isPending || mqttUpdate.isPending, onFinish },
        onDelete: mqttDelete.mutateAsync,
    };
}
