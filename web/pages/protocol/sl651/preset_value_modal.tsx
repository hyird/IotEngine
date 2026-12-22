import { Button, Form, Input } from 'antd';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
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
    const [form] = Form.useForm();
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
            <Form form={form} layout="vertical">
                <Form.Item label="预设值选项" tooltip="配置后指令下发时可从下拉列表选择">
                    <Form.List name="options">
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
                                                <Form.Item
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
                                                </Form.Item>
                                            ),
                                        },
                                        {
                                            label: '实际值',
                                            render: (field) => (
                                                <Form.Item
                                                    name={[field.name, 'value']}
                                                    rules={[
                                                        { required: true, message: '请输入值' },
                                                    ]}
                                                    className="!mb-0"
                                                >
                                                    <Input />
                                                </Form.Item>
                                            ),
                                        },
                                        {
                                            label: '操作',
                                            action: true,
                                            render: (field) => (
                                                <Button
                                                    type="link"
                                                    danger
                                                    onClick={() => remove(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            ),
                                        },
                                    ]}
                                />
                                <Button type="dashed" className="mt-3" onClick={() => add()} block>
                                    + 添加预设值
                                </Button>
                            </>
                        )}
                    </Form.List>
                </Form.Item>
            </Form>
        </FormModal>
    );
}
