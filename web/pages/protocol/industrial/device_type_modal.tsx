import { toast } from '@heroui/react/toast';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input, NumberInput, PasswordInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import type { ProtocolConfigItem } from '../protocol.types';
import { buildDeviceTypeBasicConfig, getDeviceTypeBasicFormValues } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import type { DeviceTypeBasicFormValues } from '../shared/device_type.types';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import type { ProtocolConfigSave } from '../shared/use_config_shell';
import { industrialConfigSchema } from './industrial.schema';
import type { IndustrialConfig, IndustrialProtocol } from './industrial.types';

function defaultIndustrialConnection(protocol: IndustrialProtocol): IndustrialConfig['connection'] {
    if (protocol === 'MC') {
        return {
            frame: '3E',
            network: 0,
            station: 255,
            moduleIo: 1023,
            multidrop: 0,
            monitoringTimer: 16,
        };
    }
    if (protocol === 'FINS') {
        return {
            sourceNetwork: 0,
            sourceNode: 0,
            sourceUnit: 0,
            destinationNetwork: 0,
            destinationNode: 0,
            destinationUnit: 0,
        };
    }
    return {
        version: '2007',
        wakeupBytes: 4,
        writePassword: '',
        operatorCode: '',
    };
}

interface IndustrialTypeModalProps {
    protocol: IndustrialProtocol;
    label: string;
    open: boolean;
    current?: ProtocolConfigItem<IndustrialProtocol>;
    save: ProtocolConfigSave;
    onCancel: () => void;
    afterClose: () => void;
}

export function IndustrialTypeModal({
    protocol,
    label,
    open: typeOpen,
    current: editingType,
    save,
    onCancel,
    afterClose,
}: IndustrialTypeModalProps) {
    const [typeForm] = useForm<
        DeviceTypeBasicFormValues & { config: Pick<IndustrialConfig, 'connection'> }
    >();
    const prevTypeOpen = useRef(false);
    const connectionFields: {
        name: keyof IndustrialConfig['connection'];
        label: string;
        max: number;
        min?: number;
    }[] =
        protocol === 'MC'
            ? [
                  { name: 'network', label: '网络号', max: 255 },
                  { name: 'station', label: '目标站号（本机 255）', max: 255 },
                  { name: 'moduleIo', label: '目标模块 I/O 号（十进制）', max: 65535 },
                  { name: 'multidrop', label: '多点站号', max: 255 },
                  {
                      name: 'monitoringTimer',
                      label: '监视定时器（每单位 250 ms）',
                      min: 1,
                      max: 65535,
                  },
              ]
            : protocol === 'FINS'
              ? [
                    { name: 'sourceNetwork', label: '源网络号', max: 127 },
                    { name: 'sourceNode', label: '源节点号（0 为自动分配）', max: 254 },
                    { name: 'sourceUnit', label: '源单元号', max: 255 },
                    { name: 'destinationNetwork', label: '目标网络号', max: 127 },
                    { name: 'destinationNode', label: '目标节点号（0 使用握手结果）', max: 254 },
                    { name: 'destinationUnit', label: '目标单元号', max: 255 },
                ]
              : [{ name: 'wakeupBytes', label: '唤醒字节数', max: 4 }];

    useLayoutEffect(() => {
        if (typeOpen && !prevTypeOpen.current) {
            typeForm.resetFields();
            typeForm.setFieldsValue({
                ...getDeviceTypeBasicFormValues(protocol, editingType),
                config: {
                    connection: editingType
                        ? editingType.config.connection
                        : defaultIndustrialConnection(protocol),
                },
            });
        }
        prevTypeOpen.current = typeOpen;
    }, [typeOpen, editingType, protocol, typeForm]);
    return (
        <FormModal
            open={typeOpen}
            title={`${editingType ? '编辑' : '新增'}${label}设备类型`}
            onCancel={onCancel}
            afterClose={() => {
                afterClose();
                typeForm.resetFields();
            }}
            confirmLoading={save.isPending}
            onOk={async () => {
                const values = await typeForm.validateFields();
                const next: IndustrialConfig = {
                    ...values.config,
                    ...buildDeviceTypeBasicConfig(protocol, values),
                    points: editingType?.config.points ?? [],
                };
                const validation = industrialConfigSchema(protocol).safeParse(next);
                if (!validation.success) {
                    toast.danger(validation.error.issues[0].message);
                    return;
                }
                await save.mutateAsync({
                    protocol,
                    id: editingType?.id,
                    name: values.name,
                    enabled: values.enabled,
                    remark: values.remark,
                    config: next,
                });
                onCancel();
            }}
        >
            <Form name={`industrial-type-${protocol}`} form={typeForm}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES[protocol]} />
                <SectionDivider plain className="!my-4">
                    连接参数
                </SectionDivider>
                {protocol === 'MC' && (
                    <Field name={['config', 'connection', 'frame']} label="二进制帧格式">
                        <Select
                            options={[
                                { value: '3E', label: '3E' },
                                { value: '4E', label: '4E（带事务号）' },
                            ]}
                        />
                    </Field>
                )}
                {protocol === 'DLT645' && (
                    <Field name={['config', 'connection', 'version']} label="协议版本">
                        <Select
                            options={[
                                { value: '2007', label: 'DL/T645-2007' },
                                { value: '1997', label: 'DL/T645-1997' },
                            ]}
                        />
                    </Field>
                )}
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    {connectionFields.map((field) => (
                        <Field
                            key={field.name}
                            name={['config', 'connection', field.name]}
                            label={field.label}
                            rules={[{ required: true }]}
                        >
                            <NumberInput
                                className="w-full"
                                min={field.min ?? 0}
                                max={field.max}
                                precision={0}
                            />
                        </Field>
                    ))}
                </div>
                {protocol === 'DLT645' && (
                    <>
                        <Field
                            name={['config', 'connection', 'writePassword']}
                            label="写入认证（权限字节＋密码，按报文字节顺序）"
                            tooltip="只读采集可留空；配置可写点位时需填写。"
                        >
                            <PasswordInput maxLength={8} autoComplete="new-password" />
                        </Field>
                        <Field
                            name={['config', 'connection', 'operatorCode']}
                            label="操作者代码（2007 版写入需要，8 位 HEX）"
                        >
                            <Input maxLength={8} />
                        </Field>
                    </>
                )}
            </Form>
        </FormModal>
    );
}
