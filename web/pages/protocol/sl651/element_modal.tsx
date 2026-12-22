import { AutoComplete, Col, Form, Input, InputNumber, Row, Select } from 'antd';
import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import type { DeviceTypeCommonConfig, Protocol, SL651 } from '../protocol.types';
import type { DeviceModalProps } from '../shared/device_modal';
import { PointAccessFields } from '../shared/point_access_fields';
import { useFilterableGroupOptions } from '../shared/point_groups';
import { EncodeList } from './element';

interface ElementModalProps extends DeviceModalProps {
    mode: 'create' | 'edit';
    typeId?: string;
    funcId?: string;
    current?: SL651.Element;
    types: Protocol.ItemFor<'SL651'>[];
}

export function ElementModal({
    open,
    mode,
    typeId,
    funcId,
    current,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: ElementModalProps) {
    const [form] = Form.useForm();
    const positionMode = Form.useWatch('positionMode', form);
    const groupNames = useMemo(() => {
        const type = types.find((t) => t.id === typeId);
        const groups = new Set<string>();
        for (const func of type?.config.funcs || []) {
            for (const element of func.elements || []) {
                const group = normalizeGroupName(element.group);
                if (group) groups.add(group);
            }
            for (const element of func.responseElements || []) {
                const group = normalizeGroupName(element.group);
                if (group) groups.add(group);
            }
        }
        const currentGroup = normalizeGroupName(current?.group);
        if (currentGroup) groups.add(currentGroup);
        return Array.from(groups);
    }, [current?.group, typeId, types]);
    const groupOptions = useFilterableGroupOptions(groupNames);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !typeId || !funcId) return;
        form.resetFields();
        form.setFieldsValue(current ?? { encode: 'BCD', length: 1, digits: 0 });
        form.setFieldValue(
            'visible',
            !current ||
                (
                    types.find((item) => item.id === typeId)?.config as
                        | DeviceTypeCommonConfig
                        | undefined
                )?.pointVisibility?.[current.id] !== false
        );
    }, [current, form, funcId, open, typeId, types]);
    const handleOk = async () => {
        if (!typeId || !funcId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const elementFields = {
            name: values.name,
            group: normalizeGroupName(values.group) || undefined,
            position:
                values.positionMode === 'OFFSET'
                    ? values.position
                    : String(values.position ?? '').replace(/\s/g, ''),
            positionMode: values.positionMode ?? 'GUIDE',
            encode: values.encode,
            length: values.length,
            digits: values.digits,
            unit: values.unit,
            remark: values.remark,
        };
        const pointId = mode === 'create' ? createUuid() : current?.id;
        if (!pointId) return;
        const newFuncs = config.funcs.map((f) => {
            if (f.id !== funcId) return f;
            const newElements: SL651.Element[] =
                mode === 'create'
                    ? [...(f.elements || []), { id: pointId, ...elementFields }]
                    : f.elements.map((e) =>
                          e.id === current?.id ? { ...e, ...elementFields } : e
                      );
            return { ...f, elements: newElements };
        });
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'SL651',
            config: {
                funcs: newFuncs,
                pointVisibility: { ...config.pointVisibility, [pointId]: values.visible },
            },
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            open={open}
            title={mode === 'create' ? '新增要素' : '编辑要素'}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            onOk={handleOk}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical">
                <Row gutter={12}>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="要素名称"
                            name="name"
                            rules={[{ required: true, message: '请输入名称' }]}
                        >
                            <Input />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="分组"
                            name="group"
                            tooltip="留空归入未分组；拖动到其他分组可换组"
                        >
                            <AutoComplete
                                allowClear
                                options={groupOptions.options}
                                placeholder="例如：基础信息、告警、控制"
                                filterOption={false}
                                onOpenChange={groupOptions.onOpenChange}
                                onSearch={groupOptions.onSearch}
                            />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item label="定位方式" name="positionMode" initialValue="GUIDE">
                            <Select
                                options={[
                                    { value: 'GUIDE', label: '按引导符' },
                                    { value: 'OFFSET', label: '固定位置' },
                                ]}
                                onChange={(value) =>
                                    form.setFieldValue('position', value === 'OFFSET' ? 0 : '')
                                }
                            />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label={positionMode === 'OFFSET' ? '正文偏移（字节）' : '引导符（HEX）'}
                            name="position"
                            tooltip={
                                positionMode === 'OFFSET'
                                    ? '从流水号首字节计 0，分包先重组；偏移 8 跳过流水号和发报时间。'
                                    : undefined
                            }
                            rules={[
                                {
                                    required: true,
                                    message:
                                        positionMode === 'OFFSET'
                                            ? '请输入正文偏移'
                                            : '请输入引导符',
                                },
                            ]}
                        >
                            {positionMode === 'OFFSET' ? (
                                <InputNumber
                                    min={0}
                                    max={8388607}
                                    precision={0}
                                    className="!w-full"
                                />
                            ) : (
                                <Input placeholder="例如：3912、FFB028 或 F3F3" />
                            )}
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="编码"
                            name="encode"
                            rules={[{ required: true, message: '请选择编码' }]}
                        >
                            <Select options={EncodeList.map((e) => ({ value: e, label: e }))} />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="长度（变长要素填 0）"
                            name="length"
                            rules={[{ required: true, message: '请输入长度' }]}
                        >
                            <InputNumber min={0} className="!w-full" />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item label="单位" name="unit">
                            <Input placeholder="例如 V、℃、m³/s" />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            label="小数位数"
                            name="digits"
                            rules={[{ required: true, message: '请输入小数位数' }]}
                        >
                            <InputNumber min={0} max={7} className="!w-full" />
                        </Form.Item>
                    </Col>
                </Row>
                <PointAccessFields />
                <Form.Item label="备注" name="remark">
                    <Input.TextArea rows={2} />
                </Form.Item>
            </Form>
        </FormModal>
    );
}
