import { FormModal } from '@/components/form_modal';
import { Field, Form } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import type { LinkFormValues } from './link_form';
import { LinkTargets } from './link_targets';
import type { useLinkEditor } from './use_link_editor';

export function LinkFormModal({ editor }: { editor: ReturnType<typeof useLinkEditor> }) {
    return (
        <FormModal
            open={editor.open}
            title={editor.editing ? '编辑链路' : '新建链路'}
            onCancel={editor.close}
            afterClose={editor.afterClose}
            onOk={() => editor.form.submit()}
            confirmLoading={editor.saving}
            destroyOnHidden
        >
            <Form<LinkFormValues> form={editor.form} onFinish={editor.onFinish}>
                <Field name="id" hidden>
                    <Input />
                </Field>
                <Field
                    label="链路名称"
                    name="name"
                    rules={[{ required: true, message: '请输入链路名称' }]}
                >
                    <Input placeholder="链路名称" />
                </Field>
                <Field
                    label="模式"
                    name="mode"
                    rules={[{ required: true, message: '请选择模式' }]}
                    tooltip={editor.editing ? '链路创建后模式不可修改' : undefined}
                >
                    <Select
                        disabled={Boolean(editor.editing)}
                        options={editor.modes.map((value) => ({ value, label: value }))}
                        onChange={editor.changeMode}
                    />
                </Field>
                <Field
                    label="协议"
                    name="protocol"
                    rules={[{ required: true, message: '请选择协议' }]}
                    tooltip={editor.editing ? '链路创建后协议不可修改' : undefined}
                >
                    <Select
                        disabled={Boolean(editor.editing)}
                        options={editor.protocols.map((value) => ({ value, label: value }))}
                        onChange={editor.changeProtocol}
                    />
                </Field>
                <Field noStyle shouldUpdate={(previous, next) => previous.mode !== next.mode}>
                    {({ getFieldValue }) =>
                        getFieldValue('mode') === 'TCP Server' ? (
                            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                <Field
                                    label="监听IP"
                                    name="ip"
                                    rules={[{ required: true, message: '请输入监听IP' }]}
                                >
                                    <Input placeholder="0.0.0.0" disabled />
                                </Field>
                                <Field
                                    label="监听端口"
                                    name="port"
                                    rules={[
                                        { required: true, message: '请输入监听端口' },
                                        {
                                            type: 'number',
                                            min: 1,
                                            max: 65535,
                                            message: '端口范围 1-65535',
                                        },
                                    ]}
                                >
                                    <NumberInput
                                        className="!w-full"
                                        min={1}
                                        max={65535}
                                        placeholder="如: 8080"
                                    />
                                </Field>
                            </div>
                        ) : (
                            <LinkTargets mqtt={editor.mqtt} newTarget={editor.newTarget} />
                        )
                    }
                </Field>
                <Field
                    label="状态"
                    name="status"
                    rules={[{ required: true, message: '请选择状态' }]}
                >
                    <Select
                        options={[
                            { value: 'enabled', label: '启用' },
                            { value: 'disabled', label: '禁用' },
                        ]}
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
