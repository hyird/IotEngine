import {
    AutoComplete,
    Button,
    Form,
    Input,
    Popconfirm,
    Select,
    Space,
    Switch,
    Table,
    Tooltip,
} from 'antd';
import { useMemo } from 'react';
import { normalizeGroupName } from '@/utils/group_key';
import type { MqttPoint } from '../protocol.types';
import { useFilterableGroupOptions } from '../shared/point_groups';
import type { MqttTemplateDraft } from './editor.types';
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
    const form = Form.useFormInstance<MqttTemplateDraft>();
    const groupNames = useMemo(
        () => [...new Set(points.map((point) => normalizeGroupName(point.group)).filter(Boolean))],
        [points]
    );
    const groupOptions = useFilterableGroupOptions(groupNames);
    return (
        <>
            <Table<MqttPoint>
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
                            <Form.Item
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
                            </Form.Item>
                        ),
                    },
                    {
                        title: '分组',
                        width: 140,
                        render: (_, point, index) => (
                            <Form.Item name={['points', index, 'group']} className="mb-0">
                                <AutoComplete
                                    aria-label={`${point.name}分组`}
                                    allowClear
                                    options={groupOptions.options}
                                    placeholder="未分组"
                                    filterOption={false}
                                    onOpenChange={groupOptions.onOpenChange}
                                    onSearch={groupOptions.onSearch}
                                />
                            </Form.Item>
                        ),
                    },
                    {
                        title: '类型',
                        width: 120,
                        render: (_, point, index) => (
                            <Form.Item name={['points', index, 'dataType']} className="mb-0">
                                <Select
                                    aria-label={`${point.name}类型`}
                                    options={MQTT_POINT_TYPES}
                                />
                            </Form.Item>
                        ),
                    },
                    {
                        title: '单位',
                        width: 100,
                        render: (_, point, index) => (
                            <Form.Item name={['points', index, 'unit']} className="mb-0">
                                <Input aria-label={`${point.name}单位`} maxLength={32} />
                            </Form.Item>
                        ),
                    },
                    {
                        title: '操作',
                        width: 130,
                        fixed: 'right',
                        render: (_, point) => (
                            <Space size={4}>
                                <Tooltip title="显示：关闭后仅隐藏展示，仍继续采集、计算、存储和告警。">
                                    <Form.Item
                                        name={['pointVisibility', point.id]}
                                        valuePropName="checked"
                                        initialValue
                                        noStyle
                                    >
                                        <Switch size="small" aria-label={`显示${point.name}`} />
                                    </Form.Item>
                                </Tooltip>
                                <Popconfirm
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
                                    <Button size="small" type="text" danger>
                                        删除
                                    </Button>
                                </Popconfirm>
                            </Space>
                        ),
                    },
                ]}
                expandable={{
                    expandedRowKeys: expandedPoints,
                    onExpandedRowsChange: (keys) => setExpandedPoints(keys.map(String)),
                    expandedRowRender: (point, index) => (
                        <>
                            <div className="mb-3 break-all text-xs text-slate-500">
                                属性 ID：{point.id}
                            </div>
                            <Form.List name={['points', index, 'enumValues']}>
                                {(fields, { add, remove: removeValue }) => (
                                    <>
                                        {fields.map((field) => (
                                            <div
                                                key={field.key}
                                                className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] gap-x-2"
                                            >
                                                <Form.Item
                                                    name={[field.name, 'input']}
                                                    label="枚举原值"
                                                >
                                                    <Input maxLength={256} />
                                                </Form.Item>
                                                <Form.Item
                                                    name={[field.name, 'output']}
                                                    label="转换值"
                                                >
                                                    <Input maxLength={256} />
                                                </Form.Item>
                                                <Button
                                                    className="mt-7"
                                                    onClick={() => removeValue(field.name)}
                                                >
                                                    删除
                                                </Button>
                                            </div>
                                        ))}
                                        <Button
                                            size="small"
                                            disabled={fields.length >= 64}
                                            onClick={() =>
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
                            </Form.List>
                        </>
                    ),
                }}
            />
            <Button
                className="mt-3"
                disabled={points.length >= 256}
                onClick={() => {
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
