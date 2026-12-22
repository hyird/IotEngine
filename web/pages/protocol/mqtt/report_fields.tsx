import { Button } from '@heroui/react/button';
import { Field, FieldList, useFormInstance, useWatch } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { ConfirmAction } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { FormListCards } from '../shared/form_list_cards';
import type { MessageEditorProps, MqttTemplateDraft } from './editor.types';
import { MqttMessageInput } from './message_input';

const EMPTY_MQTT_REPORTS: NonNullable<MqttTemplateDraft['reports']> = [];

export function ReportFields({
    points,
    properties,
    disabled,
    validateMessages,
    invalidatePreview,
}: MessageEditorProps & { invalidatePreview: () => void }) {
    const form = useFormInstance<MqttTemplateDraft>();
    const reports: NonNullable<MqttTemplateDraft['reports']> =
        useWatch('reports', { form, preserve: true }) ?? EMPTY_MQTT_REPORTS;
    return (
        <FieldList name="reports">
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
                                        <Field name={[field.name, 'id']} hidden>
                                            <Input />
                                        </Field>
                                        <Field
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
                                        </Field>
                                    </>
                                ),
                            },
                            {
                                label: '上报 Topic',
                                tooltip:
                                    'Topic 用 {param:固有属性名} 引用设备值；共享 Topic 时，在模板中引用所选设备标识固有属性。',
                                render: (field) => (
                                    <Field name={[field.name, 'topic']} className="!mb-0">
                                        <MqttMessageInput
                                            label={`上报消息 ${field.name + 1} Topic`}
                                            points={points}
                                            properties={properties}
                                            topic
                                            report
                                        />
                                    </Field>
                                ),
                            },
                            {
                                label: '订阅 QoS',
                                render: (field) => (
                                    <Field name={[field.name, 'qos']} className="!mb-0">
                                        <Select
                                            options={[0, 1, 2].map((value) => ({
                                                value,
                                                label: `QoS ${value}`,
                                            }))}
                                        />
                                    </Field>
                                ),
                            },
                            {
                                label: '数据时间',
                                tooltip:
                                    '选择 $time 时，上报模板必须包含且只能包含一个完整的 "$time"。',
                                render: (field) => (
                                    <Field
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
                                    </Field>
                                ),
                            },
                            {
                                label: '设备时间格式',
                                render: (field) => (
                                    <Field name={[field.name, 'timeFormat']} className="!mb-0">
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
                                    </Field>
                                ),
                            },
                            {
                                label: '上报消息模板',
                                tooltip:
                                    '用 $point:属性名 绑定消息属性，$param:固有属性名 标记设备标识。所有 JSON 字段均由你定义。',
                                render: (field) => (
                                    <Field name={[field.name, 'reportTemplate']} className="!mb-0">
                                        <MqttMessageInput
                                            label={`上报消息 ${field.name + 1} 模板`}
                                            points={points}
                                            properties={properties}
                                            report
                                        />
                                    </Field>
                                ),
                            },
                            {
                                label: '操作',
                                action: true,
                                render: (field) => (
                                    <ConfirmAction
                                        title="删除此上报消息？"
                                        disabled={fields.length === 1}
                                        onConfirm={() => {
                                            remove(field.name);
                                            invalidatePreview();
                                        }}
                                    >
                                        <Button
                                            size="sm"
                                            variant="danger-soft"
                                            isDisabled={fields.length === 1}
                                        >
                                            删除消息
                                        </Button>
                                    </ConfirmAction>
                                ),
                            },
                        ]}
                    />
                    <div className="inline-flex flex-wrap items-center gap-2 mt-3">
                        <Button
                            variant="outline"
                            isDisabled={fields.length >= 32}
                            onPress={() =>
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
                        <Button variant="outline" onPress={validateMessages}>
                            校验消息配置
                        </Button>
                    </div>
                </>
            )}
        </FieldList>
    );
}
