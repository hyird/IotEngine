import { expect, test } from 'bun:test';
import { linkFormValues, linkSavePayload } from '../../../web/pages/link/form/link_form';
import { saveLinkSchema } from '../../../web/pages/link/link.schema';
import type { Link } from '../../../web/pages/link/link.types';

const broker: Link.Item = {
    id: 'broker-link',
    name: 'Broker',
    protocol: 'MQTT',
    status: 'enabled',
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:00Z',
    endpoint: {
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: ['primary', 'secondary'].map((id) => ({
            id,
            name: id,
            ip: `${id}.example.com`,
            port: 1883,
            status: 'enabled',
            mqtt: { clientId: id, username: 'reader', hasPassword: true },
        })),
    },
};

test('编辑多目标链路时仅清除明确指定的凭据，不回写密码标记', () => {
    const form = linkFormValues(broker);
    const [primary, secondary] = form.targets;
    if (!primary.mqtt || !secondary.mqtt) throw new Error('缺少 MQTT 配置');
    secondary.mqtt.clearPassword = true;
    const { endpoint } = saveLinkSchema.parse(linkSavePayload(form));
    const targets = JSON.parse(JSON.stringify(endpoint.targets));
    expect(targets[0].mqtt).toEqual({ clientId: 'primary', username: 'reader' });
    expect(targets[1].mqtt).toEqual({ clientId: 'secondary', username: 'reader', password: null });
    expect(broker.endpoint.targets[1].mqtt).not.toHaveProperty('clearPassword');
});

test('切为监听模式后不提交旧目标和凭据', () => {
    const form = linkFormValues(broker);
    const payload = linkSavePayload({ ...form, protocol: 'Modbus', mode: 'TCP Server', port: 502 });
    expect(saveLinkSchema.parse(payload).endpoint).toEqual({
        mode: 'TCP Server',
        ip: '0.0.0.0',
        port: 502,
        targets: [],
    });
});
