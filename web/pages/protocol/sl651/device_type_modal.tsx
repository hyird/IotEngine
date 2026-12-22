import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm } from '@/components/ui/form';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { buildDeviceTypeBasicConfig } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import { getSl651DeviceTypeFormValues } from './device_type';

interface Sl651DeviceTypeModalProps extends DeviceModalProps {
    mode: 'create' | 'edit';
    current?: ProtocolConfigItem<'SL651'>;
}

export function Sl651DeviceTypeModal({
    open,
    mode,
    current,
    onCancel,
    afterClose,
    saveMutation,
}: Sl651DeviceTypeModalProps) {
    const [form] = useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(getSl651DeviceTypeFormValues(current));
    }, [current, form, open]);
    const handleOk = async () => {
        const values = await form.validateFields();
        const existingConfig = current?.config ?? { funcs: [] };
        await saveMutation.mutateAsync({
            id: current?.id,
            protocol: 'SL651',
            name: values.name,
            enabled: values.enabled,
            config: {
                ...existingConfig,
                responseMode: values.responseMode,
                ...buildDeviceTypeBasicConfig('SL651', values),
            },
            remark: values.remark,
        });
        onCancel();
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增设备类型' : '编辑设备类型'}
            open={open}
            onOk={handleOk}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} initialValues={getSl651DeviceTypeFormValues()}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.SL651} />
                <SectionDivider plain className="!my-4">
                    协议参数
                </SectionDivider>
                <Field
                    label="应答模式"
                    name="responseMode"
                    rules={[{ required: true, message: '请选择应答模式' }]}
                >
                    <Select
                        options={[
                            { value: 'M1', label: 'M1 - 发送/无回答' },
                            { value: 'M2', label: 'M2 - 发送/确认' },
                            { value: 'M3', label: 'M3 - 多包发送/确认' },
                            { value: 'M4', label: 'M4 - 查询/响应' },
                        ]}
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
