import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { ByteOrderOptions, buildDeviceTypeBasicConfig } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import { getModbusDeviceTypeFormValues, normalizePacketConfig } from './device_type';
import { normalizeModbusRegisters } from './registers';

const numericInputClassName = 'min-w-0 flex-1';

const numericUnitClassName = 'pointer-events-none !w-20 text-center';

interface ModbusDeviceTypeModalProps extends DeviceModalProps {
    mode: 'create' | 'edit';
    current?: ProtocolConfigItem<'Modbus'>;
}

export function ModbusDeviceTypeModal({
    open,
    mode,
    current,
    onCancel,
    afterClose,
    saveMutation,
}: ModbusDeviceTypeModalProps) {
    const [form] = useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(getModbusDeviceTypeFormValues(current));
    }, [current, form, open]);
    const handleOk = async () => {
        const values = await form.validateFields();
        const existingConfig = current?.config ?? { registers: [] };
        const packet = normalizePacketConfig({
            mergeGap: values.packetMergeGap,
            maxQuantity: values.packetMaxQuantity,
        });
        await saveMutation.mutateAsync({
            id: current?.id,
            protocol: 'Modbus',
            name: values.name,
            enabled: values.enabled,
            config: {
                byteOrder: values.byteOrder,
                ...buildDeviceTypeBasicConfig('Modbus', values),
                packet,
                registers: normalizeModbusRegisters(existingConfig.registers),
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
            <Form form={form} initialValues={getModbusDeviceTypeFormValues()}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.Modbus} />
                <SectionDivider plain className="!my-4">
                    协议参数
                </SectionDivider>
                <Field
                    label="字节序"
                    name="byteOrder"
                    rules={[{ required: true, message: '请选择字节序' }]}
                    tooltip="不同字节序将影响寄存器值解析"
                >
                    <Select options={ByteOrderOptions} />
                </Field>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field
                        label="组包地址间隙"
                        tooltip="地址间隙 <= 该值时会合并成同一读包，0 表示只合并连续地址"
                    >
                        <div className="flex w-full items-stretch gap-1">
                            <Field name="packetMergeGap" noStyle>
                                <NumberInput min={0} max={2000} className={numericInputClassName} />
                            </Field>
                            <Input
                                value="寄存器"
                                readOnly
                                tabIndex={-1}
                                className={numericUnitClassName}
                                aria-label="单位：寄存器"
                            />
                        </div>
                    </Field>
                    <Field label="单包最大寄存器数" tooltip="每个读包最多读取的字寄存器数量">
                        <div className="flex w-full items-stretch gap-1">
                            <Field name="packetMaxQuantity" noStyle>
                                <NumberInput min={1} max={125} className={numericInputClassName} />
                            </Field>
                            <Input
                                value="个"
                                readOnly
                                tabIndex={-1}
                                className={numericUnitClassName}
                                aria-label="单位：个"
                            />
                        </div>
                    </Field>
                </div>
            </Form>
        </FormModal>
    );
}
