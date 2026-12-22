import { Button, Divider, Form, Input, Select, Table } from 'antd';
import { HelpTip } from '@/components/help_tip';
import type { MqttTemplateDraft } from './editor.types';
import { MQTT_POINT_TYPES } from './point';

export function PropertyFields({
    properties,
}: {
    properties: NonNullable<MqttTemplateDraft['parameters']>;
}) {
    return (
        <>
            <Divider titlePlacement="start">
                <span className="inline-flex items-center gap-1.5">
                    固有属性
                    <HelpTip title='在这里定义固有属性名称和类型，具体值在设备管理中逐项填写。控制消息用 "$param:固有属性名" 引用。' />
                </span>
            </Divider>
            <Form.Item
                name="identityProperty"
                label="设备标识符"
                rules={[
                    {
                        required: true,
                        message: '请选择设备标识固有属性',
                    },
                ]}
                tooltip="自行定义一个文本固有属性，再选择它作为设备标识符；具体值在设备管理中填写。"
            >
                <Select
                    placeholder="选择用户定义的固有属性"
                    options={properties
                        .filter(
                            (property) => property.dataType === 'STRING' && property.name.trim()
                        )
                        .map((property) => ({
                            value: property.name,
                            label: property.name,
                        }))}
                />
            </Form.Item>
            <Form.List name="parameters">
                {(fields, { add, remove }) => (
                    <>
                        <Table
                            rowKey="key"
                            size="small"
                            pagination={false}
                            dataSource={fields}
                            scroll={{ x: 480 }}
                            columns={[
                                {
                                    title: '固有属性名称',
                                    render: (_, field) => (
                                        <Form.Item
                                            name={[field.name, 'name']}
                                            className="mb-0"
                                            rules={[
                                                {
                                                    required: true,
                                                    whitespace: true,
                                                    message: '请输入固有属性名称',
                                                },
                                            ]}
                                        >
                                            <Input
                                                aria-label={`固有属性 ${field.name + 1} 名称`}
                                                maxLength={100}
                                                placeholder="例如 stationAddress"
                                            />
                                        </Form.Item>
                                    ),
                                },
                                {
                                    title: '类型',
                                    width: 130,
                                    render: (_, field) => (
                                        <Form.Item
                                            name={[field.name, 'dataType']}
                                            className="mb-0"
                                            rules={[{ required: true }]}
                                        >
                                            <Select
                                                aria-label={`固有属性 ${field.name + 1} 类型`}
                                                options={[
                                                    ...MQTT_POINT_TYPES,
                                                    {
                                                        value: 'JSON',
                                                        label: 'JSON',
                                                    },
                                                ]}
                                            />
                                        </Form.Item>
                                    ),
                                },
                                {
                                    title: '操作',
                                    width: 80,
                                    render: (_, field) => (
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
                        <Button
                            className="mt-3"
                            disabled={fields.length >= 256}
                            onClick={() =>
                                add({
                                    name: '',
                                    dataType: 'STRING',
                                })
                            }
                        >
                            添加固有属性
                        </Button>
                    </>
                )}
            </Form.List>
        </>
    );
}
