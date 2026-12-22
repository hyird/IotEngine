import { Button } from '@heroui/react/button';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, FieldList, Form, useForm } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { FormListCards } from '../shared/form_list_cards';
import type { SL651Element } from './sl651.types';

interface PresetValueModalProps extends DeviceModalProps {
    typeId?: string;
    funcId?: string;
    element?: SL651Element;
    types: ProtocolConfigItem<'SL651'>[];
}

export function PresetValueModal({
    open,
    typeId,
    funcId,
    element,
    types,
    onCancel,
    afterClose,
    saveMutation,
}: PresetValueModalProps) {
    const [form] = useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !element) return;
        form.resetFields();
        form.setFieldsValue({ options: element.options || [] });
    }, [element, form, open]);
    const handleOk = async () => {
        if (!typeId || !funcId || !element) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const newFuncs = type.config.funcs.map((f) => {
            if (f.id !== funcId) return f;
            const newElements = f.elements.map((e) =>
                e.id === element.id ? { ...e, options: values.options } : e
            );
            return { ...f, elements: newElements };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onCancel();
    };
    return (
        <FormModal
            open={open}
            title={`配置预设值 - ${element?.name}`}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
            width={600}
        >
            <Form form={form}>
                <Field label="预设值选项" tooltip="配置后指令下发时可从下拉列表选择">
                    <FieldList name="options">
                        {(fields, { add, remove, move }) => (
                            <>
                                <FormListCards
                                    fields={fields}
                                    move={move}
                                    disabled={saveMutation.isPending}
                                    details={[
                                        {
                                            label: '显示名称',
                                            render: (field) => (
                                                <Field
                                                    name={[field.name, 'label']}
                                                    rules={[
                                                        {
                                                            required: true,
                                                            message: '请输入名称',
                                                        },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Field>
                                            ),
                                        },
                                        {
                                            label: '实际值',
                                            render: (field) => (
                                                <Field
                                                    name={[field.name, 'value']}
                                                    rules={[
                                                        { required: true, message: '请输入值' },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Field>
                                            ),
                                        },
                                        {
                                            label: '操作',
                                            action: true,
                                            render: (field) => (
                                                <Button
                                                    variant="danger-soft"
                                                    onPress={() => remove(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            ),
                                        },
                                    ]}
                                />
                                <Button
                                    variant="outline"
                                    className="border-dashed mt-3"
                                    onPress={() => add()}
                                    fullWidth
                                >
                                    + 添加预设值
                                </Button>
                            </>
                        )}
                    </FieldList>
                </Field>
            </Form>
        </FormModal>
    );
}
