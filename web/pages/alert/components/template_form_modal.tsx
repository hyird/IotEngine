import { Button } from '@heroui/react/button';
import type { UseMutationResult } from '@tanstack/react-query';
import { Plus } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { Loading } from '@/components/ui/feedback';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput, TextArea } from '@/components/ui/input';
import { AutoComplete, Select } from '@/components/ui/select';
import { useProtocolConfigDetail, useProtocolConfigOptions } from '../../protocol/protocol.service';
import type { ProtocolType } from '../../protocol/protocol.types';
import type { Alert } from '../alert.types';
import {
    ConditionEditor,
    type EditableCondition,
    editableCondition,
} from './alert_condition_editor';
import {
    EMPTY_ELEMENT_OPTIONS,
    PROTOCOL_TYPE_OPTIONS,
    protocolElementOptions,
} from './rule_form_modal';

interface TemplateFormValues {
    id?: string;
    name: string;
    category?: string;
    description?: string;
    severity: Alert.Severity;
    logic: 'and' | 'or';
    silence_duration: number;
    recovery_condition: string;
    recovery_wait_seconds: number;
    protocol_config_id?: string;
}
interface AlertTemplateFormModalProps {
    open: boolean;
    editing: Alert.TemplateItem | null;
    editingDetail?: Alert.TemplateDetail | null;
    saveMutation: UseMutationResult<
        void,
        Error,
        Alert.TemplateDto & {
            id?: string;
        },
        unknown
    >;
    onClose: () => void;
    afterClose?: () => void;
}
export function AlertTemplateFormModal({
    open,
    editing,
    editingDetail,
    saveMutation,
    onClose,
    afterClose,
}: AlertTemplateFormModalProps) {
    const [form] = useForm<TemplateFormValues>();
    const [conditions, setConditions] = useState<EditableCondition[]>([]);
    const [protocolType, setProtocolType] = useState<ProtocolType | ''>('');
    const initializedKeyRef = useRef<string | null>(null);
    // 根据协议类型获取配置选项列表
    const { data: configOptionsData } = useProtocolConfigOptions(protocolType as ProtocolType, {
        enabled: open && !!protocolType,
    });
    const configOptions = configOptionsData?.list ?? [];
    // 监听表单中选中的协议配置 ID
    const selectedConfigId = useWatch('protocol_config_id', form);
    // 获取协议配置详情以提取要素
    const { data: protocolConfig, isLoading: isLoadingConfig } = useProtocolConfigDetail(
        selectedConfigId,
        { enabled: open && !!selectedConfigId }
    );
    // 从协议配置中提取要素选项
    const elementOptions = useMemo(
        () =>
            protocolConfig?.config ? protocolElementOptions(protocolConfig) : EMPTY_ELEMENT_OPTIONS,
        [protocolConfig]
    );
    useEffect(() => {
        if (!open) {
            initializedKeyRef.current = null;
            return;
        }
        const targetKey = editing ? (editingDetail ? `edit:${editingDetail.id}` : null) : 'create';
        if (!targetKey || initializedKeyRef.current === targetKey) return;
        initializedKeyRef.current = targetKey;
        if (editing && editingDetail) {
            if (editingDetail.protocol_config_id && editing.protocol_type) {
                setProtocolType(editing.protocol_type as ProtocolType);
            } else {
                setProtocolType('');
            }
            form.resetFields();
            form.setFieldsValue({
                id: editingDetail.id,
                name: editingDetail.name,
                category: editingDetail.category ?? '',
                description: editingDetail.description ?? '',
                severity: editingDetail.severity,
                logic: editingDetail.logic,
                silence_duration: editingDetail.silence_duration,
                recovery_condition: editingDetail.recovery_condition,
                recovery_wait_seconds: editingDetail.recovery_wait_seconds,
                protocol_config_id: editingDetail.protocol_config_id || undefined,
            });
            setConditions((editingDetail.conditions || []).map(editableCondition));
        } else {
            form.resetFields();
            form.setFieldsValue({
                severity: 'warning',
                logic: 'and',
                silence_duration: 300,
                recovery_condition: 'reverse',
                recovery_wait_seconds: 60,
            });
            setConditions([]);
            setProtocolType('');
        }
    }, [open, editing, editingDetail, form]);
    const addCondition = () => {
        setConditions((prev) => [
            ...prev,
            editableCondition({
                type: 'threshold',
                elementKey: '',
                operator: '>',
                value: '',
            }),
        ]);
    };
    const updateCondition = (index: number, value: Alert.Condition) => {
        setConditions((prev) =>
            prev.map((condition, current) =>
                current === index ? { ...value, _key: condition._key } : condition
            )
        );
    };
    const removeCondition = (index: number) => {
        setConditions((prev) => prev.filter((_, i) => i !== index));
    };
    const onFinish = (values: TemplateFormValues) => {
        // 从选中的协议配置推导 applicable_protocols
        const applicableProtocols = protocolType ? [protocolType] : [];
        saveMutation.mutate(
            {
                ...values,
                conditions: conditions.map(({ _key: _unused, ...condition }) => condition),
                applicable_protocols: applicableProtocols,
            },
            {
                onSuccess: () => {
                    onClose();
                },
            }
        );
    };
    return (
        <FormModal
            open={open}
            title={editing ? '编辑模板' : '新建模板'}
            onCancel={onClose}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saveMutation.isPending}
            destroyOnHidden
        >
            <Form<TemplateFormValues> form={form} onFinish={onFinish}>
                <Field name="id" hidden>
                    <Input />
                </Field>

                <Field
                    label="模板名称"
                    name="name"
                    rules={[{ required: true, message: '请输入模板名称' }]}
                >
                    <Input placeholder="如：高温告警模板" />
                </Field>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="分类" name="category">
                        <AutoComplete
                            options={['温度', '水位', '流量', '压力', '湿度', '通用'].map((v) => ({
                                value: v,
                            }))}
                            placeholder="选择或输入分类"
                            filterOption
                        />
                    </Field>

                    <Field label="协议类型">
                        <Select
                            value={protocolType || undefined}
                            onChange={(v) => {
                                setProtocolType(v ?? '');
                                form.setFieldValue('protocol_config_id', undefined);
                            }}
                            allowClear
                            placeholder="选择协议"
                            options={PROTOCOL_TYPE_OPTIONS}
                        />
                    </Field>
                </div>

                <Field
                    label="设备类型（协议配置）"
                    name="protocol_config_id"
                    rules={[{ required: true, message: '请选择设备类型' }]}
                >
                    <Select
                        showSearch
                        placeholder={protocolType ? '选择设备类型' : '请先选择协议类型'}
                        disabled={!protocolType}
                        options={configOptions.map((c) => ({ label: c.name, value: c.id }))}
                    />
                </Field>

                <Field label="描述" name="description">
                    <TextArea rows={2} placeholder="模板描述（可选）" />
                </Field>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="严重级别" name="severity">
                        <Select
                            options={[
                                { value: 'critical', label: '严重' },
                                { value: 'warning', label: '警告' },
                                { value: 'info', label: '信息' },
                            ]}
                        />
                    </Field>

                    <Field label="条件逻辑" name="logic">
                        <Select
                            options={[
                                { value: 'and', label: '全部满足 (AND)' },
                                { value: 'or', label: '任一满足 (OR)' },
                            ]}
                        />
                    </Field>
                </div>

                <div className="mb-4">
                    <div className="flex items-center justify-between mb-2">
                        <span className="font-medium">
                            告警条件
                            {isLoadingConfig && selectedConfigId && (
                                <Loading size="small" className="ml-2" />
                            )}
                        </span>
                        <Button
                            className="border-dashed"
                            variant="outline"
                            size="sm"
                            onPress={addCondition}
                        >
                            <Plus size="1em" />
                            添加条件
                        </Button>
                    </div>
                    {conditions.length === 0 && (
                        <div className="text-muted text-center py-4 border border-dashed rounded">
                            {selectedConfigId
                                ? '暂无条件，请点击"添加条件"'
                                : '请先选择设备类型，再添加条件'}
                        </div>
                    )}
                    {conditions.map((cond, index) => (
                        <ConditionEditor
                            key={cond._key}
                            value={cond}
                            elementOptions={elementOptions}
                            onChange={(v) => updateCondition(index, v)}
                            onRemove={() => removeCondition(index)}
                        />
                    ))}
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field label="冷却时间" name="silence_duration">
                        <NumberInput min={0} max={86400} suffix="秒" className="w-full" />
                    </Field>

                    <Field label="恢复策略" name="recovery_condition">
                        <Select
                            options={[
                                { value: 'reverse', label: '条件反向恢复' },
                                { value: 'auto_60', label: '自动恢复 (60秒)' },
                                { value: 'auto_300', label: '自动恢复 (5分钟)' },
                                { value: 'auto_900', label: '自动恢复 (15分钟)' },
                                { value: 'auto_3600', label: '自动恢复 (1小时)' },
                            ]}
                        />
                    </Field>
                </div>

                <Field label="恢复等待" name="recovery_wait_seconds">
                    <NumberInput min={0} max={86400} suffix="秒" className="w-full" />
                </Field>
            </Form>
        </FormModal>
    );
}
