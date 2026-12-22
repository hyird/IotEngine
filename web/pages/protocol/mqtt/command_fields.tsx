import { Button, Checkbox, Form, Input, Popconfirm } from 'antd';
import { JsonEditor } from '@/components/json_editor';
import type { MqttCommandMessage, MqttPoint } from '../protocol.types';
import { FormListCards } from '../shared/form_list_cards';
import { mqttCommandPoints } from './command.schema';
import type { MessageEditorProps } from './editor.types';
import { MqttMessageInput } from './message_input';

export function CommandFields({
    points,
    properties,
    commands,
    disabled,
    validateMessages,
}: MessageEditorProps & { commands: MqttCommandMessage[] }) {
    return (
        <Form.List name="commands">
            {(fields, { add, remove: removeCommand, move }) => (
                <>
                    <FormListCards
                        fields={fields}
                        minItemWidth={640}
                        move={move}
                        disabled={disabled}
                        details={[
                            {
                                label: '消息名称',
                                required: true,
                                render: (field) => (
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
                                            aria-label={`控制消息 ${field.name + 1} 名称`}
                                            maxLength={100}
                                            placeholder="例如：设置目标温度"
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '控制 Topic',
                                tooltip:
                                    '可插入 {param:固有属性名} 或 {point:属性名}，每个占位符独占一层。',
                                render: (field) => (
                                    <Form.Item name={[field.name, 'topic']} className="!mb-0">
                                        <MqttMessageInput
                                            label={`控制消息 ${field.name + 1} Topic`}
                                            points={points}
                                            properties={properties}
                                            topic
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '控制消息模板',
                                tooltip:
                                    '使用 "$point:属性名" 引用本次填写的控制值，"$param:固有属性名" 引用设备固有属性。字段名称、结构和指令关联值均由你定义。',
                                render: (field) => (
                                    <Form.Item name={[field.name, 'template']} className="!mb-0">
                                        <MqttMessageInput
                                            label={`控制消息 ${field.name + 1} 模板`}
                                            points={points}
                                            properties={properties}
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '设备回执规则（JSON，可选）',
                                tooltip:
                                    'matchFields 与原指令同路径字段比较，须包含用户定义的必填控制属性；关联值应在每次操作中唯一。超时不会自动重发。留空时仅确认 Broker 接收。',
                                render: (field) => (
                                    <Form.Item
                                        name={[field.name, 'response']}
                                        getValueProps={(value: unknown) => ({
                                            value:
                                                typeof value === 'string'
                                                    ? value
                                                    : value
                                                      ? JSON.stringify(value, null, 2)
                                                      : '',
                                        })}
                                        className="!mb-0"
                                    >
                                        <JsonEditor
                                            label={`${commands[field.name]?.name || `控制消息 ${field.name + 1}`}回执规则 JSON`}
                                            placeholder={
                                                '{"topic":"用户定义的设备回执 Topic","matchFields":["/用户定义的关联字段"],"codeField":"/用户定义的结果字段","successCode":0,"timeoutMs":10000}'
                                            }
                                        />
                                    </Form.Item>
                                ),
                            },
                            {
                                label: '必填控制点',
                                tooltip:
                                    '仅列出当前 Topic 或消息引用的属性。Topic 和数组直接引用的属性必须设为必填。',
                                render: (field) => {
                                    const command = commands[field.name];
                                    let referenced: MqttPoint[] = [];
                                    try {
                                        referenced = mqttCommandPoints(
                                            command?.template || '{}',
                                            points,
                                            command?.topic || ''
                                        );
                                    } catch {
                                        /* 编辑中的模板由保存校验报告错误。 */
                                    }
                                    return (
                                        <Form.Item
                                            name={[field.name, 'requiredPointIds']}
                                            className="!mb-0"
                                        >
                                            <Checkbox.Group
                                                options={referenced.map((point) => ({
                                                    label: point.name,
                                                    value: point.id,
                                                }))}
                                            />
                                        </Form.Item>
                                    );
                                },
                            },
                            {
                                label: '操作',
                                action: true,
                                render: (field) => (
                                    <Popconfirm
                                        title="删除此控制消息？"
                                        onConfirm={() => removeCommand(field.name)}
                                    >
                                        <Button size="small" type="text" danger>
                                            删除消息
                                        </Button>
                                    </Popconfirm>
                                ),
                            },
                        ]}
                    />
                    <Button
                        disabled={fields.length >= 32}
                        onClick={() => {
                            add({
                                id: crypto.randomUUID(),
                                name: '',
                                topic: '',
                                template: '{}',
                                requiredPointIds: [],
                            });
                        }}
                    >
                        添加控制消息
                    </Button>
                    <Button className="ml-2" onClick={validateMessages}>
                        校验消息配置
                    </Button>
                </>
            )}
        </Form.List>
    );
}
