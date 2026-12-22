import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Notice } from '@/components/ui/feedback';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import type { ProtocolConfigItem } from '../protocol.types';
import { buildDeviceTypeBasicConfig, getDeviceTypeBasicFormValues } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import type { DeviceTypeBasicFormValues } from '../shared/device_type.types';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import type { ProtocolConfigSave } from '../shared/use_config_shell';
import type { ExternalIoHardwareModel } from './external_io.types';

interface ExternalIoTypeModalProps {
    open: boolean;
    editing?: ProtocolConfigItem<'ExternalIO'>;
    hardwareModels: ExternalIoHardwareModel[];
    loadingModels: boolean;
    modelsError: Error | null;
    saveMutation: ProtocolConfigSave;
    onCancel: () => void;
    afterClose: () => void;
    onSuccess: (name: string) => void;
}

export function ExternalIoTypeModal({
    open,
    editing,
    hardwareModels,
    loadingModels,
    modelsError,
    saveMutation,
    onCancel,
    afterClose,
    onSuccess,
}: ExternalIoTypeModalProps) {
    const [form] = useForm<DeviceTypeBasicFormValues & { edgeNodeModel: string }>();
    const prevOpen = useRef(false);
    const selectedModel = useWatch('edgeNodeModel', form);
    const selectedHardware = hardwareModels.find((item) => item.model === selectedModel);
    useLayoutEffect(() => {
        if (open && !prevOpen.current) {
            form.resetFields();
            form.setFieldsValue({
                ...getDeviceTypeBasicFormValues('ExternalIO', editing),
                edgeNodeModel: editing?.config.edgeNodeModel,
            });
        }
        prevOpen.current = open;
    }, [open, editing, form]);

    return (
        <FormModal
            open={open}
            title={editing ? '编辑外部 IO 配置' : '新增外部 IO 配置'}
            onCancel={onCancel}
            afterClose={() => {
                afterClose();
                form.resetFields();
            }}
            onOk={() => form.submit()}
            confirmLoading={saveMutation.isPending}
        >
            <Form
                name="external-io-config"
                form={form}
                onFinish={async (values) => {
                    if (!hardwareModels.some((item) => item.model === values.edgeNodeModel)) {
                        form.setFields([
                            { name: 'edgeNodeModel', errors: ['请选择受支持的边缘节点型号'] },
                        ]);
                        return;
                    }
                    const previous = editing?.config;
                    await saveMutation.mutateAsync({
                        id: editing?.id,
                        protocol: 'ExternalIO',
                        name: values.name,
                        enabled: values.enabled,
                        remark: values.remark,
                        config: {
                            points: [],
                            ...previous,
                            ...buildDeviceTypeBasicConfig('ExternalIO', values),
                            edgeNodeModel: values.edgeNodeModel,
                        },
                    });
                    onCancel();
                    onSuccess(values.name);
                }}
            >
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.ExternalIO} />
                <SectionDivider plain className="!my-4">
                    协议参数
                </SectionDivider>
                <Field
                    name="edgeNodeModel"
                    label="边缘节点型号"
                    rules={[{ required: true, message: '请选择边缘节点型号' }]}
                    tooltip={
                        editing?.config.points.length
                            ? '已有点位时型号固定；如需其他型号，请新增方案。'
                            : '型号决定 IO 类型和通道数量，保存后在右侧添加点位。'
                    }
                >
                    <Select
                        loading={loadingModels}
                        disabled={Boolean(editing?.config.points.length)}
                        placeholder="请选择边缘节点型号"
                        options={hardwareModels.map((item) => ({
                            value: item.model,
                            label: item.model,
                        }))}
                    />
                </Field>
                {selectedHardware && (
                    <div className="inline-flex flex-wrap items-center gap-2">
                        {['DI', 'DO', 'AI'].map((kind) => (
                            <StatusChip key={kind}>
                                {kind}{' '}
                                {
                                    selectedHardware.channels.filter(
                                        (channel) => channel.kind === kind
                                    ).length
                                }{' '}
                                路
                            </StatusChip>
                        ))}
                    </div>
                )}
                {modelsError && (
                    <Notice type="error" showIcon title="边缘节点型号加载失败，请重试。" />
                )}
            </Form>
        </FormModal>
    );
}
