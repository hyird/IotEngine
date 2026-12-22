import { FormModal } from '@/components/form_modal';
import { Switch } from '@/components/ui/choice';
import { Notice } from '@/components/ui/feedback';
import { Field, Form, useWatch } from '@/components/ui/form';
import { Input, NumberInput, PasswordInput } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { EVENT_TYPE_OPTIONS } from '../delivery/events';
import { STATUS_OPTIONS } from '../form/status_options';
import type { Access } from '../open_access.types';
import type { useMqtt } from './use_mqtt';

export function MqttFormModal({
    editor,
    accessKeys,
}: {
    editor: ReturnType<typeof useMqtt>['editor'];
    accessKeys: Access.KeyItem[];
}) {
    const { form, open, editing, close, afterClose, saving, onFinish } = editor;
    const keyId = useWatch('accessKeyId', form);
    const selected = accessKeys.find((key) => key.id === keyId);
    const availableEvents = EVENT_TYPE_OPTIONS.filter((event) =>
        selected?.scopes.includes(
            event.value.startsWith('device.alert.')
                ? 'alert:read'
                : event.value.startsWith('device.command.')
                  ? 'device:command'
                  : 'device:realtime'
        )
    );
    return (
        <FormModal
            open={open}
            title={editing ? '编辑 MQTT 推送' : '新建 MQTT 推送'}
            onCancel={close}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saving}
            destroyOnHidden
        >
            <Form form={form} onFinish={onFinish}>
                <Notice
                    className="mb-4"
                    type="info"
                    showIcon
                    title="按授权范围推送"
                    description="继承调用配置的设备和权限。Topic 固定为 iot/{deviceId}，通过 JSON 的 event 字段区分事件。使用 MQTT 3.1.1 / QoS 1；接收方请按 deliveryId 去重。"
                />
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field
                        label="绑定调用配置"
                        name="accessKeyId"
                        required
                        extra={
                            selected
                                ? `当前继承 ${selected.deviceIds.length} 台设备`
                                : '先选择调用配置'
                        }
                    >
                        <Select
                            options={accessKeys.map((key) => ({ label: key.name, value: key.id }))}
                            onChange={() => form.setFieldValue('eventTypes', [])}
                        />
                    </Field>
                    <Field label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Field>
                    <Field label="名称" name="name" required>
                        <Input maxLength={64} />
                    </Field>
                    <Field label="投递超时" name="timeoutSeconds" required>
                        <NumberInput min={1} max={30} suffix="秒" className="w-full" />
                    </Field>
                </div>
                <Field
                    label="Broker 地址"
                    name="brokerUrl"
                    required
                    tooltip="mqtt://host:1883 或 mqtts://host:8883；TLS 会验证服务器证书和主机名。"
                >
                    <Input placeholder="mqtts://broker.example.com:8883" />
                </Field>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="用户名" name="username">
                        <Input autoComplete="off" />
                    </Field>
                    <Field
                        label="密码"
                        name="password"
                        tooltip={editing?.hasPassword ? '已保存密码；留空保留原值' : '可选'}
                    >
                        <PasswordInput autoComplete="new-password" />
                    </Field>
                </div>
                {editing?.hasPassword && (
                    <Field label="清除已保存密码" name="clearPassword" valuePropName="checked">
                        <Switch />
                    </Field>
                )}
                <Field label="推送事件" name="eventTypes" required>
                    <Select
                        mode="multiple"
                        options={availableEvents}
                        placeholder="选择调用配置授权的事件"
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
