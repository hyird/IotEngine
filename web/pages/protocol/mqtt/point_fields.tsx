import { Button } from '@heroui/react/button';
import { useMemo } from 'react';
import { Switch } from '@/components/ui/choice';
import { DataTable } from '@/components/ui/data_table';
import { Field, FieldList, useFormInstance } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { ConfirmAction, Tooltip } from '@/components/ui/popover';
import { AutoComplete, Select } from '@/components/ui/select';
import { normalizeGroupName } from '@/utils/group_key';
import { useFilterableGroupOptions } from '../shared/point_groups';
import type { MqttTemplateDraft } from './editor.types';
import type { MqttPoint } from './mqtt.types';
import { MQTT_POINT_TYPES } from './point';

interface PointFieldsProps {
    points: MqttPoint[];
    expandedPoints: string[];
    setExpandedPoints: (ids: string[]) => void;
    invalidatePreview: () => void;
}

export function PointFields({
    points,
    expandedPoints,
    setExpandedPoints,
    invalidatePreview,
}: PointFieldsProps) {
    const form = useFormInstance<MqttTemplateDraft>();
    const groupNames = useMemo(
        () => [...new Set(points.map((point) => normalizeGroupName(point.group)).filter(Boolean))],
        [points]
    );
    const groupOptions = useFilterableGroupOptions(groupNames);
    return (
        <>
            <DataTable<MqttPoint>
                rowKey="id"
                size="small"
                pagination={false}
                dataSource={points}
                scroll={{ x: 650 }}
                columns={[
                    {
                        title: '属性名称',
                        width: 160,
                        render: (_, _point, index) => (
                            <Field
                                name={['points', index, 'name']}
                                className="mb-0"
                                rules={[
                                    {
                                        required: true,
                                        whitespace: true,
                                        max: 100,
                                        message: '请输入属性名称',
                                    },
                                ]}
                            >
                                <Input aria-label={`属性 ${index + 1} 名称`} maxLength={100} />
                            </Field>
                        ),
                    },
                    {
                        title: '分组',
                        width: 140,
                        render: (_, point, index) => (
                            <Field name={['points', index, 'group']} className="mb-0">
                                <AutoComplete
                                    aria-label={`${point.name}分组`}
                                    allowClear
                                    options={groupOptions.options}
                                    placeholder="未分组"
                                    filterOption={false}
                                    onOpenChange={groupOptions.onOpenChange}
                                    onSearch={groupOptions.onSearch}
                                />
                            </Field>
                        ),
                    },
                    {
                        title: '类型',
                        width: 120,
                        render: (_, point, index) => (
                            <Field name={['points', index, 'dataType']} className="mb-0">
                                <Select
                                    aria-label={`${point.name}类型`}
                                    options={MQTT_POINT_TYPES}
                                />
                            </Field>
                        ),
                    },
                    {
                        title: '单位',
                        width: 100,
                        render: (_, point, index) => (
                            <Field name={['points', index, 'unit']} className="mb-0">
                                <Input aria-label={`${point.name}单位`} maxLength={32} />
                            </Field>
                        ),
                    },
                    {
                        title: '操作',
                        width: 130,
                        fixed: 'right',
                        render: (_, point) => (
                            <div className="inline-flex items-center gap-1">
                                <Tooltip title="显示：关闭后仅隐藏展示，仍继续采集、计算、存储和告警。">
                                    <Field
                                        name={['pointVisibility', point.id]}
                                        valuePropName="checked"
                                        initialValue
                                        noStyle
                                    >
                                        <Switch size="small" aria-label={`显示${point.name}`} />
                                    </Field>
                                </Tooltip>
                                <ConfirmAction
                                    title="删除此属性？相关消息引用需要同步修改。"
                                    onConfirm={() => {
                                        form.setFieldValue(
                                            'points',
                                            form
                                                .getFieldValue('points')
                                                .filter(
                                                    (current: MqttPoint) => current.id !== point.id
                                                )
                                        );
                                        invalidatePreview();
                                    }}
                                >
                                    <Button size="sm" variant="danger-soft">
                                        删除
                                    </Button>
                                </ConfirmAction>
                            </div>
                        ),
                    },
                ]}
                expandable={{
                    expandedRowKeys: expandedPoints,
                    onExpandedRowsChange: (keys) => setExpandedPoints(keys.map(String)),
                    expandedRowRender: (point, index) => (
                        <>
                            <div className="mb-3 break-all text-xs text-muted">
                                属性 ID：{point.id}
                            </div>
                            <FieldList name={['points', index, 'enumValues']}>
                                {(fields, { add, remove: removeValue }) => (
                                    <>
                                        {fields.map((field) => (
                                            <div
                                                key={field.key}
                                                className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] gap-x-2"
                                            >
                                                <Field
                                                    name={[field.name, 'input']}
                                                    label="枚举原值"
                                                >
                                                    <Input maxLength={256} />
                                                </Field>
                                                <Field name={[field.name, 'output']} label="转换值">
                                                    <Input maxLength={256} />
                                                </Field>
                                                <Button
                                                    variant="outline"
                                                    className="mt-7"
                                                    onPress={() => removeValue(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            </div>
                                        ))}
                                        <Button
                                            variant="outline"
                                            size="sm"
                                            isDisabled={fields.length >= 64}
                                            onPress={() =>
                                                add({
                                                    input: '',
                                                    output: '',
                                                })
                                            }
                                        >
                                            添加枚举映射
                                        </Button>
                                    </>
                                )}
                            </FieldList>
                        </>
                    ),
                }}
            />
            <Button
                variant="outline"
                className="mt-3"
                isDisabled={points.length >= 256}
                onPress={() => {
                    form.setFieldValue('points', [
                        ...form.getFieldValue('points'),
                        {
                            id: crypto.randomUUID(),
                            name: '',
                            field: '',
                            dataType: 'DOUBLE',
                        },
                    ]);
                    invalidatePreview();
                }}
            >
                添加属性
            </Button>
        </>
    );
}
