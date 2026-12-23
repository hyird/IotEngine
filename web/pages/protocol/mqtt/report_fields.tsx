import { Button, Form, Input, Popconfirm, Select, Space } from 'antd';
import { FormListCards } from '../shared/form_list_cards';
import type { MessageEditorProps, MqttTemplateDraft } from './editor.types';
import { MqttMessageInput } from './message_input';
import { MQTT_SUBSCRIPTION_QOS } from './mqtt.types';

const QOS_OPTIONS = MQTT_SUBSCRIPTION_QOS.map((value) => ({ value, label: `QoS ${value}` }));

const EMPTY_MQTT_REPORTS: NonNullable<MqttTemplateDraft['reports']> = [];

export function ReportFields({
    points,
    properties,
    disabled,
    validateMessages,
    invalidatePreview,
}: MessageEditorProps & { invalidatePreview: () => void }) {
    const form = Form.useFormInstance<MqttTemplateDraft>();
    const reports: NonNullable<MqttTemplateDraft['reports']> =
        Form.useWatch('reports', { form, preserve: true }) ?? EMPTY_MQTT_REPORTS;
    return (
        <Form.List name="reports">
            {(fields, { add, remove, move }) => (
                <>
                    <FormListCards
                        fields={fields}
                        minItemWidth={640}
                        move={(from, to) => {
                            move(from, to);
                            invalidatePreview();
                        }}
                        disabled={disabled}
                        details={[
                            {
                                label: '消息名称',
                                required: true,
                                render: (field) => (
                                    <>
                                        <Form.Item name={[field.name, 'id']} hidden>
                                            <Input />
                                        </Form.Item>
                                        <Form.Item
                                            name={[field.name, 'name']}
                                            rules={[
                                                {
                                                    required: true,
                                                    whitespace: true,
                                                    max: 100,
                                                    message: '请输入消息名称',
                                                },
                                            ]}
                                            className="!mb-0"
                                        >
                                            <Input
                                                aria-label={`上报消息 ${field.name + 1} 名称`}
                                                maxLength={100}
                                            />
                                        </Form.Item>
                                    </>
                                ),
                            },
                            {
                                label: '上报 Topic',
                                tooltip:
                                    'Topic 用 {param:固有属性名} 引用设备值；共享 Topic 时，在模板中引用所选设备标识固有属性。',
                                render: (field) => (
                                    <Form.Item name={[field.name, 'topic']} className="!mb-0">
                                        <MqttMessageInput
                                            label={`上报消息 ${field.name + 1} Topic`}
                                            points={points}
                                            properties={properties}
                                            topic
                                            report
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '订阅 QoS',
                                tooltip:
                                    '设备也需使用 QoS 1 或 2 发布。QoS 0 消息仍可接收，但断线期间不保证补发。',
                                render: (field) => (
                                    <Form.Item name={[field.name, 'qos']} className="!mb-0">
                                        <Select
                                            aria-label={`上报消息 ${field.name + 1} 订阅 QoS`}
                                            options={QOS_OPTIONS}
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '数据时间',
                                tooltip:
                                    '选择 $time 时，上报模板必须包含且只能包含一个完整的 "$time"。',
                                render: (field) => (
                                    <Form.Item
                                        name={[field.name, 'timeSource']}
                                        rules={[
                                            {
                                                required: true,
                                                message: '请选择数据时间',
                                            },
                                        ]}
                                        className="!mb-0"
                                    >
                                        <Select
                                            options={[
                                                {
                                                    value: 'payload',
                                                    label: '$time',
                                                },
                                                {
                                                    value: 'received',
                                                    label: '以上报时间为准',
                                                },
                                            ]}
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '设备时间格式',
                                render: (field) => (
                                    <Form.Item name={[field.name, 'timeFormat']} className="!mb-0">
                                        <Select
                                            disabled={reports[field.name]?.timeSource !== 'payload'}
                                            options={[
                                                {
                                                    value: 'unix_ms',
                                                    label: 'Unix 毫秒',
                                                },
                                                {
                                                    value: 'unix_s',
                                                    label: 'Unix 秒',
                                                },
                                                {
                                                    value: 'iso8601',
                                                    label: 'ISO 8601',
                                                },
                                            ]}
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '上报消息模板',
                                tooltip:
                                    '用 $point:属性名 绑定消息属性，$param:固有属性名 标记设备标识。所有 JSON 字段均由你定义。',
                                render: (field) => (
                                    <Form.Item
                                        name={[field.name, 'reportTemplate']}
                                        className="!mb-0"
                                    >
                                        <MqttMessageInput
                                            label={`上报消息 ${field.name + 1} 模板`}
                                            points={points}
                                            properties={properties}
                                            report
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '操作',
                                action: true,
                                render: (field) => (
                                    <Popconfirm
                                        title="删除此上报消息？"
                                        disabled={fields.length === 1}
                                        onConfirm={() => {
                                            remove(field.name);
                                            invalidatePreview();
                                        }}
                                    >
                                        <Button
                                            size="small"
                                            type="text"
                                            danger
                                            disabled={fields.length === 1}
                                        >
                                            删除消息
                                        </Button>
                                    </Popconfirm>
                                ),
                            },
                        ]}
                    />
                    <Space wrap className="mt-3">
                        <Button
                            disabled={fields.length >= 32}
                            onClick={() =>
                                add({
                                    id: crypto.randomUUID(),
                                    name: `上报消息 ${fields.length + 1}`,
                                    topic: '',
                                    reportTemplate: '{}',
                                    qos: 1,
                                    timeFormat: 'unix_ms',
                                    timeSource: 'received',
                                })
                            }
                        >
                            添加上报消息
                        </Button>
                        <Button onClick={validateMessages}>校验消息配置</Button>
                    </Space>
                </>
            )}
        </Form.List>
    );
}
