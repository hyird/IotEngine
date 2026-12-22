import { Button } from '@heroui/react/button';
import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, FieldList, Form, useForm } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { AutoComplete, Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { FormListCards } from '../shared/form_list_cards';
import { useFilterableGroupOptions } from '../shared/point_groups';
import { EncodeList } from './element';
import type { SL651Element, SL651Func } from './sl651.types';

interface ResponseElementsModalProps extends DeviceModalProps {
    typeId?: string;
    func?: SL651Func;
    types: ProtocolConfigItem<'SL651'>[];
}

export function ResponseElementsModal({
    open,
    typeId,
    func,
    types,
    onCancel,
    afterClose,
    saveMutation,
}: ResponseElementsModalProps) {
    const [form] = useForm();
    const groupNames = useMemo(() => {
        const groups = new Set<string>();
        for (const element of [...(func?.elements || []), ...(func?.responseElements || [])]) {
            const group = normalizeGroupName(element.group);
            if (group) groups.add(group);
        }
        return Array.from(groups);
    }, [func]);
    const groupOptions = useFilterableGroupOptions(groupNames);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !func) return;
        form.resetFields();
        form.setFieldsValue({
            responseElements: func.responseElements || [],
        });
    }, [form, func, open]);
    const handleOk = async () => {
        if (!typeId || !func) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const cleanedElements = (values.responseElements || []).map(
            (ele: Partial<SL651Element>) => ({
                id: ele.id || createUuid(),
                name: ele.name?.trim(),
                group: normalizeGroupName(ele.group) || undefined,
                position:
                    typeof ele.position === 'string'
                        ? ele.position.replace(/\s/g, '')
                        : ele.position,
                positionMode: ele.positionMode ?? 'GUIDE',
                encode: ele.encode,
                length: ele.length,
                digits: Number.isFinite(ele.digits) ? ele.digits : 0,
                unit: ele.unit?.trim() || undefined,
                remark: ele.remark?.trim() || undefined,
            })
        );
        const newFuncs = type.config.funcs.map((f) => {
            if (f.id !== func.id) return f;
            return {
                ...f,
                responseElements: cleanedElements.length > 0 ? cleanedElements : undefined,
            };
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
            title={`应答要素配置 - ${func?.name} (${func?.funcCode})`}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
            width={900}
        >
            <div className="mb-4">
                <StatusChip color="blue">下行功能码</StatusChip>
                <span className="text-muted ml-2">
                    配置设备应答报文的解析要素。设备收到下行指令后会返回应答报文，这里定义如何解析应答报文中的数据。
                </span>
            </div>

            <Form form={form}>
                <FieldList name="responseElements">
                    {(fields, { add, remove, move }) => (
                        <>
                            <FormListCards
                                fields={fields}
                                move={move}
                                disabled={saveMutation.isPending}
                                details={[
                                    {
                                        label: '名称',
                                        render: (field) => (
                                            <Field
                                                name={[field.name, 'name']}
                                                rules={[
                                                    {
                                                        required: true,
                                                        whitespace: true,
                                                        message: '请输入要素名称',
                                                    },
                                                ]}
                                                className="!mb-0"
                                            >
                                                <Input placeholder="要素名称" />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '分组',
                                        render: (field) => (
                                            <Field name={[field.name, 'group']} className="!mb-0">
                                                <AutoComplete
                                                    allowClear
                                                    options={groupOptions.options}
                                                    placeholder="分组"
                                                    filterOption={false}
                                                    onOpenChange={groupOptions.onOpenChange}
                                                    onSearch={groupOptions.onSearch}
                                                />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '定位方式',
                                        render: (field) => (
                                            <Field
                                                name={[field.name, 'positionMode']}
                                                initialValue="GUIDE"
                                                className="!mb-0"
                                            >
                                                <Select
                                                    options={[
                                                        { value: 'GUIDE', label: '按引导符' },
                                                        { value: 'OFFSET', label: '固定位置' },
                                                    ]}
                                                    onChange={(value) =>
                                                        form.setFieldValue(
                                                            [
                                                                'responseElements',
                                                                field.name,
                                                                'position',
                                                            ],
                                                            value === 'OFFSET' ? 0 : ''
                                                        )
                                                    }
                                                />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '引导符 / 正文偏移',
                                        render: (field) => (
                                            <Field noStyle shouldUpdate>
                                                {() => (
                                                    <Field
                                                        name={[field.name, 'position']}
                                                        className="!mb-0"
                                                        rules={[
                                                            { required: true, message: '必填' },
                                                        ]}
                                                    >
                                                        {form.getFieldValue([
                                                            'responseElements',
                                                            field.name,
                                                            'positionMode',
                                                        ]) === 'OFFSET' ? (
                                                            <NumberInput
                                                                min={0}
                                                                max={8388607}
                                                                precision={0}
                                                                className="!w-full"
                                                            />
                                                        ) : (
                                                            <Input placeholder="例如 3912" />
                                                        )}
                                                    </Field>
                                                )}
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '编码',
                                        render: (field) => (
                                            <Field
                                                name={[field.name, 'encode']}
                                                rules={[{ required: true, message: '必填' }]}
                                                className="!mb-0"
                                            >
                                                <Select
                                                    options={EncodeList.map((value) => ({
                                                        value,
                                                        label: value,
                                                    }))}
                                                />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '字节数',
                                        render: (field) => (
                                            <Field
                                                name={[field.name, 'length']}
                                                rules={[{ required: true, message: '必填' }]}
                                                className="!mb-0"
                                            >
                                                <NumberInput min={1} className="!w-full" />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '单位',
                                        render: (field) => (
                                            <Field name={[field.name, 'unit']} className="!mb-0">
                                                <Input />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '小数位数',
                                        render: (field) => (
                                            <Field name={[field.name, 'digits']} className="!mb-0">
                                                <NumberInput min={0} max={7} className="!w-full" />
                                            </Field>
                                        ),
                                    },
                                    {
                                        label: '备注',
                                        render: (field) => (
                                            <Field name={[field.name, 'remark']} className="!mb-0">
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
                                onPress={() =>
                                    add({
                                        id: createUuid(),
                                        name: '',
                                        group: undefined,
                                        position: '',
                                        encode: 'BCD',
                                        length: 1,
                                        digits: 0,
                                    })
                                }
                                fullWidth
                                className="border-dashed mt-3"
                            >
                                + 添加应答要素
                            </Button>
                        </>
                    )}
                </FieldList>
            </Form>
        </FormModal>
    );
}
