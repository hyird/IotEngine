import { AutoComplete, Form, Input, InputNumber, Modal, Select } from 'antd';
import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import type { DeviceTypeCommonConfig, Modbus, ModbusDictConfig, Protocol } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { ByteOrderOptions } from '../shared/device_type';
import { PointAccessFields } from '../shared/point_access_fields';
import { useFilterableGroupOptions } from '../shared/point_groups';
import { normalizePacketConfig } from './device_type';
import { checkAddressConflict } from './modbus.schema';
import {
    DataTypeOptions,
    getQuantityByDataType,
    normalizeModbusRegisters,
    RegisterTypeOptions,
} from './registers';

interface RegisterModalProps extends DeviceModalProps {
    mode: 'create' | 'edit';
    typeId?: string;
    current?: Modbus.Register;
    types: Protocol.ItemFor<'Modbus'>[];
}

export function RegisterModal({
    open,
    mode,
    typeId,
    current,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: RegisterModalProps) {
    const [form] = Form.useForm();
    const registerType = Form.useWatch('registerType', form);
    const dataType = Form.useWatch('dataType', form);
    const groupNames = useMemo(() => {
        const currentType = types.find((t) => t.id === typeId);
        const groups = new Set<string>();
        for (const register of currentType?.config.registers || []) {
            const group = normalizeGroupName(register.group);
            if (group) groups.add(group);
        }
        const currentGroup = normalizeGroupName(current?.group);
        if (currentGroup) groups.add(currentGroup);
        return Array.from(groups);
    }, [current?.group, typeId, types]);
    const groupOptions = useFilterableGroupOptions(groupNames);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !typeId) return;
        form.resetFields();
        if (current) {
            form.setFieldsValue({
                ...current,
                group: normalizeGroupName(current.group) || undefined,
                boolLabel0: current.dictConfig?.items?.find((i) => i.key === '0')?.label,
                boolLabel1: current.dictConfig?.items?.find((i) => i.key === '1')?.label,
            });
        } else {
            form.setFieldsValue({
                registerType: 'HOLDING_REGISTER',
                dataType: 'INT16',
                writable: false,
            });
        }
        form.setFieldValue(
            'visible',
            !current ||
                (
                    types.find((item) => item.id === typeId)?.config as
                        | DeviceTypeCommonConfig
                        | undefined
                )?.pointVisibility?.[current.id] !== false
        );
    }, [current, form, open, typeId, types]);
    const handleOk = async () => {
        if (!typeId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const registers = normalizeModbusRegisters(config.registers);
        const actualQuantity = getQuantityByDataType(values.dataType);
        if (values.address + actualQuantity - 1 > 65535) {
            Modal.error({
                title: '地址溢出',
                content: `地址 ${values.address} + 数量 ${actualQuantity} 超出范围（末地址不能超过 65535）`,
            });
            return;
        }
        const conflictCheck = checkAddressConflict(
            registers,
            {
                registerType: values.registerType,
                address: values.address,
                quantity: actualQuantity,
            },
            mode === 'edit' ? current?.id : undefined
        );
        if (conflictCheck.conflict) {
            const reg = conflictCheck.conflictWith;
            if (!reg) return;
            Modal.error({
                title: '地址冲突',
                content: `与寄存器「${reg.name}」地址范围冲突 (地址 ${reg.address}-${reg.address + reg.quantity - 1})`,
            });
            return;
        }
        let dictConfig: ModbusDictConfig | undefined;
        if (values.dataType === 'BOOL') {
            dictConfig =
                values.boolLabel0 || values.boolLabel1
                    ? {
                          items: [
                              ...(values.boolLabel0
                                  ? [{ key: '0', label: values.boolLabel0 }]
                                  : []),
                              ...(values.boolLabel1
                                  ? [{ key: '1', label: values.boolLabel1 }]
                                  : []),
                          ],
                      }
                    : undefined;
        } else {
            dictConfig = mode === 'edit' ? current?.dictConfig : undefined;
        }
        const isWritableType =
            values.registerType === 'COIL' || values.registerType === 'HOLDING_REGISTER';
        const writable = isWritableType ? !!values.writable : false;
        const group = normalizeGroupName(values.group);
        const registerFields = {
            name: values.name,
            group: group || undefined,
            registerType: values.registerType,
            address: values.address,
            dataType: values.dataType,
            byteOrder:
                values.registerType === 'HOLDING_REGISTER' ||
                values.registerType === 'INPUT_REGISTER'
                    ? values.byteOrder || undefined
                    : undefined,
            quantity: actualQuantity,
            writable,
            unit: values.unit,
            decimals: values.decimals,
            dictConfig,
            remark: values.remark,
        };
        const pointId = mode === 'create' ? createUuid() : current?.id;
        if (!pointId) return;
        const newRegisters: Modbus.Register[] =
            mode === 'create'
                ? [...registers, { id: pointId, ...registerFields }]
                : registers.map((r) => (r.id === current?.id ? { ...r, ...registerFields } : r));
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'Modbus',
            config: {
                byteOrder: config.byteOrder,
                readInterval: config.readInterval,
                packet: normalizePacketConfig(config.packet),
                registers: newRegisters,
                pointVisibility: { ...config.pointVisibility, [pointId]: values.visible },
            },
        });
        onSuccess?.();
        onCancel();
    };
    const isBitRegister = registerType === 'COIL' || registerType === 'DISCRETE_INPUT';
    const isWordRegister = registerType === 'HOLDING_REGISTER' || registerType === 'INPUT_REGISTER';
    return (
        <FormModal
            title={mode === 'create' ? '新增寄存器' : '编辑寄存器'}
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
            <Form form={form} layout="vertical">
                <Form.Item
                    label="名称"
                    name="name"
                    rules={[{ required: true, message: '请输入名称' }]}
                >
                    <Input placeholder="如：温度、湿度、电压" />
                </Form.Item>

                <Form.Item label="分组" name="group" tooltip="留空归入未分组；拖动到其他分组可换组">
                    <AutoComplete
                        allowClear
                        options={groupOptions.options}
                        placeholder="例如：基础信息、告警、控制"
                        filterOption={false}
                        onOpenChange={groupOptions.onOpenChange}
                        onSearch={groupOptions.onSearch}
                    />
                </Form.Item>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item
                        label="寄存器类型"
                        name="registerType"
                        rules={[{ required: true, message: '请选择寄存器类型' }]}
                    >
                        <Select
                            options={RegisterTypeOptions}
                            onChange={(val) => {
                                if (val === 'COIL' || val === 'DISCRETE_INPUT') {
                                    form.setFieldsValue({
                                        dataType: 'BOOL',
                                        decimals: undefined,
                                        writable: false,
                                        byteOrder: undefined,
                                    });
                                } else if (form.getFieldValue('dataType') === 'BOOL') {
                                    form.setFieldsValue({
                                        dataType: 'INT16',
                                        decimals: undefined,
                                        boolLabel0: undefined,
                                        boolLabel1: undefined,
                                    });
                                }
                                if (val === 'DISCRETE_INPUT' || val === 'INPUT_REGISTER') {
                                    form.setFieldsValue({ writable: false });
                                }
                            }}
                        />
                    </Form.Item>
                    <Form.Item
                        label="地址"
                        name="address"
                        rules={[{ required: true, message: '请输入地址' }]}
                    >
                        <InputNumber
                            min={0}
                            max={65535}
                            className="!w-full"
                            placeholder="0-65535"
                        />
                    </Form.Item>
                </div>

                <Form.Item
                    label="数据类型"
                    name="dataType"
                    rules={[{ required: true, message: '请选择数据类型' }]}
                >
                    <Select
                        options={
                            isBitRegister
                                ? [
                                      {
                                          value: 'BOOL' as const,
                                          label: 'BOOL (1 bit)',
                                          quantity: 1,
                                      },
                                  ]
                                : isWordRegister
                                  ? DataTypeOptions.filter((o) => o.value !== 'BOOL')
                                  : DataTypeOptions
                        }
                        disabled={isBitRegister}
                        onChange={() => {
                            form.setFieldsValue({
                                decimals: undefined,
                                boolLabel0: undefined,
                                boolLabel1: undefined,
                            });
                        }}
                    />
                </Form.Item>

                {isWordRegister && (
                    <Form.Item
                        label="字节序"
                        name="byteOrder"
                        tooltip="留空时继承设备配置；选择后仅覆盖当前寄存器的读写字节序"
                    >
                        <Select allowClear options={ByteOrderOptions} placeholder="继承设备配置" />
                    </Form.Item>
                )}

                {dataType === 'BOOL' && (
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item label="0 值显示" name="boolLabel0">
                            <Input placeholder="如：关闭、OFF" />
                        </Form.Item>
                        <Form.Item label="1 值显示" name="boolLabel1">
                            <Input placeholder="如：开启、ON" />
                        </Form.Item>
                    </div>
                )}

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="单位" name="unit">
                        <Input placeholder="如：V、A、℃、%" />
                    </Form.Item>
                    {(dataType === 'FLOAT32' || dataType === 'DOUBLE') && (
                        <Form.Item label="小数位数" name="decimals">
                            <InputNumber min={0} max={8} placeholder="不限制" className="!w-full" />
                        </Form.Item>
                    )}
                </div>

                <PointAccessFields
                    showWritable={registerType === 'COIL' || registerType === 'HOLDING_REGISTER'}
                />

                <Form.Item label="备注" name="remark">
                    <Input placeholder="备注信息" />
                </Form.Item>
            </Form>
        </FormModal>
    );
}
