import { useState } from 'react';
import { useForm, useWatch } from '@/components/ui/form';
import { validateForm } from '@/utils/validation';
import { saveLinkSchema } from '../link.schema';
import type { Link } from '../link.types';
import { useLinkEnums, useLinkSave } from './form.service';
import { type LinkFormValues, linkFormValues, linkSavePayload } from './link_form';

function mqttTarget(target: Link.Target): Link.Target {
    return {
        ...target,
        port: 1883,
        mqtt: target.mqtt ?? { clientId: `iot-${crypto.randomUUID()}`, keepAliveSeconds: 60 },
    };
}

function createTarget(index = 1): Link.Target {
    return {
        id: `target-${Date.now()}-${Math.random().toString(16).slice(2)}`,
        name: `目标${index}`,
        ip: '',
        port: 502,
        status: 'enabled',
    };
}

export function useLinkEditor(canQuery: boolean) {
    const { data: enums } = useLinkEnums({ enabled: canQuery });
    const [open, setOpen] = useState(false);
    const [editing, setEditing] = useState<Link.Item | null>(null);
    const [form] = useForm<LinkFormValues>();
    const mode = useWatch('mode', form);
    const mqtt = useWatch('protocol', form) === 'MQTT';
    const save = useLinkSave();
    const modes = enums?.modes ?? ['TCP Server', 'TCP Client'];
    const protocols = enums?.protocols ?? ['SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT'];
    const excludedProtocol = mode === 'TCP Client' ? 'SL651' : 'MQTT';

    function show(record: Link.Item | null) {
        setEditing(record);
        form.resetFields();
        form.setFieldsValue(
            record
                ? linkFormValues(record)
                : {
                      execution: 'collector',
                      status: 'enabled',
                      mode: 'TCP Client',
                      protocol: 'Modbus',
                      ip: '',
                      port: 0,
                      targets: [createTarget()],
                  }
        );
        setOpen(true);
    }

    function changeMode(next: Link.Mode) {
        if (next === 'TCP Server') {
            form.setFieldsValue({ ip: '0.0.0.0', port: 502, targets: [] });
        } else {
            if (form.getFieldValue('protocol') === 'SL651')
                form.setFieldValue('protocol', 'Modbus');
            form.setFieldsValue({ ip: '', port: 0, targets: [createTarget()] });
        }
    }

    function changeProtocol(protocol: Link.Protocol) {
        if (protocol === 'MQTT') {
            const targets: Link.Target[] = form.getFieldValue('targets');
            form.setFieldValue('targets', targets.map(mqttTarget));
        }
    }

    function newTarget(index: number) {
        const target = createTarget(index);
        return mqtt ? mqttTarget(target) : target;
    }

    function close() {
        setOpen(false);
    }

    function afterClose() {
        setEditing(null);
        form.resetFields();
    }

    function onFinish(values: LinkFormValues) {
        const validated = validateForm(form, saveLinkSchema, linkSavePayload(values), (path) =>
            path[0] === 'endpoint' ? path.slice(1) : path
        );
        if (!validated) return;
        save.mutate(editing ? { ...validated, id: editing.id } : validated, { onSuccess: close });
    }

    return {
        form,
        open,
        editing,
        show,
        close,
        afterClose,
        onFinish,
        saving: save.isPending,
        modes,
        protocols: protocols.filter((protocol) => protocol !== excludedProtocol),
        changeMode,
        changeProtocol,
        mqtt,
        newTarget,
    };
}
