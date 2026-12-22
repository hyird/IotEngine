import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import type { ProtocolConfigItem } from '../protocol.types';
import { buildDeviceTypeBasicConfig } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import type { ProtocolConfigSave } from '../shared/use_config_shell';
import {
    buildConnectionConfig,
    buildRemoteTsapFromRackSlot,
    connectionTypeOptions,
    connectionTypeTips,
    defaultConfig,
    getConnectionModeOptions,
    getConnectionModeTip,
    getPlcPreset,
    getS7DeviceTypeFormValues,
    plcModelOptions,
} from './connection';
import type { S7DeviceTypeFormValues } from './connection.types';
import { formatTsapValue, validateTsapValue } from './s7.schema';
import type { S7Config, S7ConnectionMode, S7ConnectionType, S7PlcModel } from './s7.types';

interface S7DeviceTypeModalProps {
    open: boolean;
    current?: ProtocolConfigItem<'S7'>;
    saveMutation: ProtocolConfigSave;
    onCancel: () => void;
    afterClose: () => void;
}

export function S7DeviceTypeModal({
    open: deviceTypeModalOpen,
    current: editingDeviceTypeItem,
    saveMutation,
    onCancel,
    afterClose,
}: S7DeviceTypeModalProps) {
    const [createForm] = useForm<S7DeviceTypeFormValues>();
    const selectedPlcModel = useWatch('plcModel', createForm) as S7PlcModel | undefined;
    const selectedConnectionType = useWatch('connectionType', createForm) as
        | S7ConnectionType
        | undefined;
    const selectedConnectionMode = useWatch('connectionMode', createForm) as
        | S7ConnectionMode
        | undefined;
    const connectionTypeTip = connectionTypeTips[selectedConnectionType || 'PG'];
    const connectionModeTip = getConnectionModeTip(selectedPlcModel, selectedConnectionMode);
    const connectionModeSelectOptions = getConnectionModeOptions(selectedPlcModel);
    const prevTypeModalOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevTypeModalOpenRef.current;
        prevTypeModalOpenRef.current = deviceTypeModalOpen;
        if (!deviceTypeModalOpen || wasOpen) return;
        createForm.resetFields();
        createForm.setFieldsValue(getS7DeviceTypeFormValues(editingDeviceTypeItem));
    }, [createForm, deviceTypeModalOpen, editingDeviceTypeItem]);
    const handlePlcModelChange = (plcModel: S7PlcModel) => {
        const preset = getPlcPreset(plcModel);
        createForm.setFieldsValue({
            connectionMode: preset.mode,
            rack: preset.rack,
            slot: preset.slot,
            localTSAP: preset.localTSAP,
            remoteTSAP: preset.remoteTSAP,
        });
    };
    const handleConnectionModeChange = (connectionMode: S7ConnectionMode) => {
        const plcModel =
            (createForm.getFieldValue('plcModel') as S7PlcModel | undefined) ?? 'S7-1200';
        const preset = getPlcPreset(plcModel);
        if (connectionMode === 'RACK_SLOT') {
            createForm.setFieldsValue({
                rack: (createForm.getFieldValue('rack') as number | undefined) ?? preset.rack,
                slot: (createForm.getFieldValue('slot') as number | undefined) ?? preset.slot,
            });
            return;
        }
        const connectionType =
            (createForm.getFieldValue('connectionType') as S7ConnectionType | undefined) ?? 'PG';
        const rack = (createForm.getFieldValue('rack') as number | undefined) ?? preset.rack;
        const slot = (createForm.getFieldValue('slot') as number | undefined) ?? preset.slot;
        const currentLocalTSAP = formatTsapValue(
            createForm.getFieldValue('localTSAP') as string | undefined
        );
        const currentRemoteTSAP = formatTsapValue(
            createForm.getFieldValue('remoteTSAP') as string | undefined
        );
        createForm.setFieldsValue({
            localTSAP: currentLocalTSAP ?? (preset.mode === 'TSAP' ? preset.localTSAP : '0100'),
            remoteTSAP:
                currentRemoteTSAP ??
                (preset.mode === 'TSAP'
                    ? preset.remoteTSAP
                    : buildRemoteTsapFromRackSlot(rack, slot, connectionType)),
        });
    };
    const handleSaveDeviceType = async () => {
        const values = await createForm.validateFields();
        if (editingDeviceTypeItem) {
            const currentConfig = editingDeviceTypeItem.config ?? defaultConfig();
            const nextConfig: S7Config = {
                ...currentConfig,
                plcModel: values.plcModel,
                connection: {
                    ...currentConfig.connection,
                    ...buildConnectionConfig(values),
                },
                ...buildDeviceTypeBasicConfig('S7', values),
            };
            await saveMutation.mutateAsync({
                id: editingDeviceTypeItem.id,
                protocol: 'S7',
                name: values.name,
                enabled: values.enabled,
                config: nextConfig,
                remark: values.remark,
            });
        } else {
            const nextConfig: S7Config = {
                ...defaultConfig(),
                deviceType: values.name,
                plcModel: values.plcModel,
                ...buildDeviceTypeBasicConfig('S7', values),
                connection: buildConnectionConfig(values),
            };
            await saveMutation.mutateAsync({
                protocol: 'S7',
                name: values.name,
                enabled: values.enabled,
                config: nextConfig,
                remark: values.remark,
            });
        }
        onCancel();
    };
    return (
        <FormModal
            title={editingDeviceTypeItem ? '编辑设备类型' : '新建设备类型'}
            open={deviceTypeModalOpen}
            confirmLoading={saveMutation.isPending}
            onCancel={onCancel}
            afterClose={() => {
                afterClose();
                createForm.resetFields();
            }}
            onOk={handleSaveDeviceType}
            forceRender
        >
            <Form form={createForm} initialValues={getS7DeviceTypeFormValues()}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.S7} />
                <SectionDivider plain className="!my-4">
                    连接参数
                </SectionDivider>
                <Field
                    name="plcModel"
                    label="PLC型号"
                    rules={[{ required: true, message: '请选择PLC型号' }]}
                    tooltip="切换型号会自动带入对应的默认连接模式和参数"
                >
                    <Select
                        options={plcModelOptions.map(({ value, label }) => ({ value, label }))}
                        onChange={(value) => handlePlcModelChange(value as S7PlcModel)}
                    />
                </Field>
                <Field
                    name="connectionMode"
                    label="连接模式"
                    rules={[{ required: true, message: '请选择连接模式' }]}
                    tooltip={connectionModeTip}
                >
                    <Select
                        options={connectionModeSelectOptions}
                        onChange={(value) => handleConnectionModeChange(value as S7ConnectionMode)}
                    />
                </Field>
                {selectedConnectionMode === 'TSAP' ? (
                    <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-2">
                        <div>
                            <Field
                                name="localTSAP"
                                label="本地 TSAP"
                                rules={[
                                    { required: true, message: '请输入本地 TSAP' },
                                    { validator: validateTsapValue },
                                ]}
                                tooltip="支持 4D57、0200、0x4D57、4D.57"
                            >
                                <Input placeholder="例如 4D57" />
                            </Field>
                        </div>
                        <div>
                            <Field
                                name="remoteTSAP"
                                label="远端 TSAP"
                                rules={[
                                    { required: true, message: '请输入远端 TSAP' },
                                    { validator: validateTsapValue },
                                ]}
                                tooltip="S7-200 常见值为 4D57 或 0200"
                            >
                                <Input placeholder="例如 4D57" />
                            </Field>
                        </div>
                    </div>
                ) : (
                    <>
                        <Field
                            name="connectionType"
                            label="连接类型"
                            rules={[{ required: true, message: '请选择连接类型' }]}
                            tooltip={connectionTypeTip}
                        >
                            <Select options={connectionTypeOptions} />
                        </Field>
                        <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-2">
                            <div>
                                <Field
                                    name="rack"
                                    label="Rack"
                                    rules={[{ required: true, message: '请输入 Rack' }]}
                                    tooltip="西门子机架号，通常从 0 开始"
                                >
                                    <NumberInput min={0} className="w-full" />
                                </Field>
                            </div>
                            <div>
                                <Field
                                    name="slot"
                                    label="Slot"
                                    rules={[{ required: true, message: '请输入 Slot' }]}
                                    tooltip="CPU 或通信模块所在槽位"
                                >
                                    <NumberInput min={0} className="w-full" />
                                </Field>
                            </div>
                        </div>
                    </>
                )}
                <Field
                    name="probeMode"
                    label="连接探测模式"
                    rules={[{ required: true, message: '请选择探测模式' }]}
                    tooltip="标准模式完成 ISO-CC 和通信协商后才读数据；兼容模式直接读；自动模式仅在标准握手超时后降级"
                >
                    <Select
                        options={[
                            { value: 'STANDARD', label: '标准模式（推荐）' },
                            { value: 'COMPATIBLE', label: '兼容模式（直接读）' },
                            { value: 'AUTO', label: '自动降级' },
                        ]}
                    />
                </Field>
                <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-2">
                    <div>
                        <Field
                            name="handshakeTimeout"
                            label="握手超时"
                            rules={[{ required: true, message: '请输入握手超时' }]}
                        >
                            <NumberInput
                                min={1000}
                                max={30000}
                                step={1000}
                                className="w-full"
                                suffix="ms"
                            />
                        </Field>
                    </div>
                    <div>
                        <Field
                            name="directProbeTimeout"
                            label="兼容探测超时"
                            rules={[{ required: true, message: '请输入兼容探测超时' }]}
                        >
                            <NumberInput
                                min={1000}
                                max={30000}
                                step={1000}
                                className="w-full"
                                suffix="ms"
                            />
                        </Field>
                    </div>
                </div>
            </Form>
        </FormModal>
    );
}
