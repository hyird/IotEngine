import { Button } from '@heroui/react/button';
import { Plus, Trash2 } from 'lucide-react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { Switch } from '@/components/ui/choice';
import { Notice } from '@/components/ui/feedback';
import { Field, FieldList, Form, useWatch } from '@/components/ui/form';
import { Input, NumberInput, PasswordInput } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { EVENT_TYPE_OPTIONS } from '../delivery/events';
import { STATUS_OPTIONS } from '../form/status_options';
import type { Access } from '../open_access.types';
import type { useWebhooks } from './use_webhooks';

export function WebhookFormModal({
    editor,
    accessKeys,
}: {
    editor: ReturnType<typeof useWebhooks>['editor'];
    accessKeys: Access.KeyItem[];
}) {
    const { form, open, editing, close, afterClose, saving, onFinish } = editor;
    const selectedAccessKeyId = useWatch('accessKeyId', form);
    const selectedAccessKey = accessKeys.find((item) => item.id === selectedAccessKeyId);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑 Webhook' : '新建 Webhook'}
            onCancel={close}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saving}
            destroyOnHidden
        >
            <Form form={form} onFinish={onFinish}>
                <Notice
                    type="info"
                    showIcon
                    className="mb-4"
                    title="设备范围说明"
                    description="Webhook 不单独配置设备，推送范围完全继承所绑定调用配置的设备列表。"
                />

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field
                        label="绑定调用配置"
                        name="accessKeyId"
                        required
                        extra={
                            selectedAccessKey
                                ? `当前继承 ${selectedAccessKey.deviceIds.length} 台设备`
                                : '请选择一个已配置设备范围的调用配置'
                        }
                    >
                        <Select
                            showSearch
                            placeholder="选择调用配置"
                            options={accessKeys.map((item) => ({
                                label: `${item.name} (${item.accessKeyPrefix})`,
                                value: item.id,
                                disabled: item.deviceIds.length === 0,
                            }))}
                        />
                    </Field>
                    <Field label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Field>
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="名称" name="name" required>
                        <Input maxLength={64} placeholder="例如：运营平台回调" />
                    </Field>
                    <Field label="超时时间" name="timeoutSeconds" required>
                        <NumberInput
                            min={1}
                            max={30}
                            suffix="秒"
                            className="!w-full"
                            placeholder="1-30"
                        />
                    </Field>
                </div>

                <Field label="回调地址" name="url" required>
                    <Input placeholder="https://example.com/webhook" />
                </Field>
                <Field
                    label="跳过 TLS 证书验证"
                    name="skipTlsVerify"
                    valuePropName="checked"
                    tooltip="仅用于自签名证书等受控环境；开启后无法验证目标服务器身份。"
                >
                    <Switch checkedChildren="已跳过" unCheckedChildren="严格验证" />
                </Field>
                <Field label="订阅事件" name="eventTypes" required>
                    <Select
                        mode="multiple"
                        options={EVENT_TYPE_OPTIONS}
                        placeholder="选择需要推送的事件"
                    />
                </Field>
                <Field
                    label="签名密钥"
                    name="secret"
                    tooltip={editing ? '留空表示保持原密钥不变' : '可选，用于生成 X-IOT-Signature'}
                >
                    <PasswordInput maxLength={255} placeholder="不填则不启用签名密钥" />
                </Field>

                <FieldList name="headers">
                    {(fields, { add, remove }) => (
                        <div className="rounded-lg border border-dashed border-border p-4">
                            <div className="mb-3 flex items-center justify-between gap-2">
                                <div className="flex items-center gap-1.5">
                                    <div className="font-medium text-foreground">自定义 Header</div>
                                    <HelpTip title="用于透传租户标识、来源系统等额外信息" />
                                </div>
                                <Button
                                    className="border-dashed"
                                    variant="outline"
                                    onPress={() => add()}
                                >
                                    <Plus size="1em" />
                                    添加 Header
                                </Button>
                            </div>
                            {fields.length === 0 && (
                                <div className="rounded-md bg-surface-secondary px-3 py-2 text-sm text-muted">
                                    当前没有额外 Header
                                </div>
                            )}
                            {fields.map((field) => (
                                <div
                                    key={field.key}
                                    className="mb-3 flex items-start gap-2 last:mb-0"
                                >
                                    <Field
                                        className="mb-0 flex-1"
                                        name={[field.name, 'key']}
                                        rules={[{ required: true, message: '请输入 Header 名称' }]}
                                    >
                                        <Input placeholder="X-Tenant-Id" />
                                    </Field>
                                    <Field
                                        className="mb-0 flex-1"
                                        name={[field.name, 'value']}
                                        rules={[{ required: true, message: '请输入 Header 值' }]}
                                    >
                                        <Input placeholder="tenant-a" />
                                    </Field>
                                    <Button
                                        isIconOnly
                                        variant="danger-soft"
                                        onPress={() => remove(field.name)}
                                    >
                                        <Trash2 size="1em" />
                                    </Button>
                                </div>
                            ))}
                        </div>
                    )}
                </FieldList>
            </Form>
        </FormModal>
    );
}
