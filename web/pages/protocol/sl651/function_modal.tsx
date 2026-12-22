import { App, Form, Input, Select } from 'antd';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { createUuid } from '@/utils/uuid';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import type { SL651Func } from './sl651.types';

interface FuncModalProps extends DeviceModalProps {
    mode: 'create' | 'edit';
    typeId?: string;
    current?: SL651Func;
    types: ProtocolConfigItem<'SL651'>[];
}

export function FuncModal({
    open,
    mode,
    typeId,
    current,
    types,
    onCancel,
    afterClose,
    saveMutation,
}: FuncModalProps) {
    const { message } = App.useApp();
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !typeId) return;
        form.resetFields();
        form.setFieldsValue(current ?? { dir: 'UP' });
    }, [current, form, open, typeId]);
    const handleOk = async () => {
        if (!typeId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const duplicate = (config.funcs || []).find(
            (f) => f.funcCode === values.funcCode && (mode === 'create' || f.id !== current?.id)
        );
        if (duplicate) {
            message.error(`功能码 ${values.funcCode} 已存在（${duplicate.name}）`);
            return;
        }
        const newFuncs: SL651Func[] =
            mode === 'create'
                ? [
                      ...(config.funcs || []),
                      {
                          id: createUuid(),
                          funcCode: values.funcCode,
                          dir: values.dir,
                          name: values.name,
                          remark: values.remark,
                          elements: [],
                      },
                  ]
                : config.funcs.map((f) =>
                      f.id === current?.id
                          ? {
                                ...f,
                                funcCode: values.funcCode,
                                dir: values.dir,
                                name: values.name,
                                remark: values.remark,
                            }
                          : f
                  );
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: { funcs: newFuncs },
        });
        onCancel();
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增功能码' : '编辑功能码'}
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
                    <Input />
                </Form.Item>
                <Form.Item
                    label="功能码"
                    name="funcCode"
                    rules={[{ required: true, message: '请输入功能码' }]}
                >
                    <Input placeholder="例如 2F" />
                </Form.Item>
                <Form.Item
                    label="方向"
                    name="dir"
                    rules={[{ required: true, message: '请选择方向' }]}
                >
                    <Select
                        options={[
                            { value: 'UP', label: '上行' },
                            { value: 'DOWN', label: '下行' },
                        ]}
                    />
                </Form.Item>
                <Form.Item label="备注" name="remark">
                    <Input.TextArea rows={3} />
                </Form.Item>
            </Form>
        </FormModal>
    );
}
