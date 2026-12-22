import { Button } from '@heroui/react/button';
import { useMemo } from 'react';
import { FormModal } from '@/components/form_modal';
import { Switch } from '@/components/ui/choice';
import { DateTimeInput } from '@/components/ui/date_time';
import { Field, Form, useWatch } from '@/components/ui/form';
import { Input, TextArea } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { STATUS_OPTIONS } from '../form/status_options';
import type { Access } from '../open_access.types';
import type { useAccessKeys } from './use_access_keys';

export function AccessKeyFormModal({
    editor,
    devices,
    devicesLoading,
}: {
    editor: ReturnType<typeof useAccessKeys>['editor'];
    devices: Access.DeviceOption[];
    devicesLoading: boolean;
}) {
    const { form, open, editing, close, afterClose, saving, onFinish } = editor;
    const selectedDeviceIds = useWatch('deviceIds', form) ?? [];
    const allowCommand = useWatch('allowCommand', form) ?? false;
    const selectableDeviceIds = useMemo(
        () =>
            devices
                .filter((device) => !allowCommand || device.canCommand)
                .map((device) => device.id),
        [allowCommand, devices]
    );
    const allDevicesSelected = useMemo(() => {
        if (!selectableDeviceIds.length || selectedDeviceIds.length < selectableDeviceIds.length)
            return false;
        const selected = new Set(selectedDeviceIds);
        return selectableDeviceIds.every((id) => selected.has(id));
    }, [selectableDeviceIds, selectedDeviceIds]);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑主动调用配置' : '新建主动调用配置'}
            onCancel={close}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saving}
            destroyOnHidden
        >
            <Form form={form} onFinish={onFinish}>
                <Field label="配置名称" name="name" required>
                    <Input maxLength={64} placeholder="例如：第三方数据平台" />
                </Field>

                <Field
                    label="可访问设备"
                    name="deviceIds"
                    required
                    extra={
                        <div className="mt-1 flex flex-wrap items-center justify-between gap-2">
                            <span>该设备范围同时用于主动调用、Webhook 和 MQTT 推送</span>
                            <div className="inline-flex items-center gap-2">
                                <Button
                                    variant="ghost"
                                    size="sm"
                                    className="text-accent !h-auto !p-0"
                                    isDisabled={!selectableDeviceIds.length || allDevicesSelected}
                                    onPress={() =>
                                        form.setFieldsValue({ deviceIds: selectableDeviceIds })
                                    }
                                >
                                    选择全部
                                </Button>
                                <Button
                                    variant="ghost"
                                    size="sm"
                                    className="text-accent !h-auto !p-0"
                                    isDisabled={!selectedDeviceIds.length}
                                    onPress={() => form.setFieldsValue({ deviceIds: [] })}
                                >
                                    清空
                                </Button>
                            </div>
                        </div>
                    }
                >
                    <Select
                        mode="multiple"
                        allowClear
                        showSearch
                        loading={devicesLoading}
                        placeholder="选择允许访问的设备"
                        options={devices.map((device) => ({
                            label: `${device.name} (${device.deviceCode || device.id})`,
                            value: device.id,
                            disabled: allowCommand && !device.canCommand,
                        }))}
                    />
                </Field>

                <div className="grid grid-cols-2 gap-x-4 sm:grid-cols-4">
                    <Field label="实时查询" name="allowRealtime" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Field>
                    <Field label="历史查询" name="allowHistory" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Field>
                    <Field label="控制下发" name="allowCommand" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Field>
                    <Field label="告警查询" name="allowAlert" valuePropName="checked">
                        <Switch checkedChildren="允许" unCheckedChildren="关闭" />
                    </Field>
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="状态" name="status" required>
                        <Select options={STATUS_OPTIONS} />
                    </Field>
                    <Field label="过期时间" name="expiresAt">
                        <DateTimeInput />
                    </Field>
                </div>

                <Field label="备注" name="remark">
                    <TextArea
                        rows={3}
                        maxLength={200}
                        placeholder="记录用途、对接方、联系人等信息"
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
