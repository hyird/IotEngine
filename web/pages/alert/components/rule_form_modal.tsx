import { Button } from '@heroui/react/button';
import type { UseMutationResult } from '@tanstack/react-query';
import { Plus } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { Loading } from '@/components/ui/feedback';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput, TextArea } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { useDeviceConfigurationList } from '../../device/device.service';
import { protocolPointOptions, useProtocolConfigDetail } from '../../protocol/protocol.service';
import {
    ACQUISITION_PROTOCOLS,
    type ProtocolConfigItem,
    type ProtocolType,
} from '../../protocol/protocol.types';
import type { Alert } from '../alert.types';
import {
    ConditionEditor,
    type EditableCondition,
    type ElementOption,
    editableCondition,
} from './alert_condition_editor';

/** 告警按遥测要素求值，与协议无关，所有协议类型均可配置。 */
export const PROTOCOL_TYPE_OPTIONS = ACQUISITION_PROTOCOLS.map((value) => ({
    label: value,
    value,
}));
export const EMPTY_ELEMENT_OPTIONS: ElementOption[] = [];

/** 从协议配置中提取可用于告警条件的要素。 */
export function protocolElementOptions(item: ProtocolConfigItem): ElementOption[] {
    if (item.protocol === 'SL651') {
        return (item.config.funcs ?? []).flatMap((f) =>
            (f.elements ?? []).map((e) => {
                const option: ElementOption = { value: e.id, label: e.name };
                if (e.encode === 'DICT' && e.dictConfig) {
                    option.dictMapType = e.dictConfig.mapType;
                    option.dictItems = e.dictConfig.items.map((d) => ({
                        key: d.key,
                        label: d.label,
                        value: d.value,
                    }));
                }
                return option;
            })
        );
    }
    if (item.protocol === 'Modbus') {
        return (item.config.registers ?? []).map((r) => {
            const option: ElementOption = { value: r.id, label: r.name };
            if (r.dictConfig?.items?.length) {
                option.dictMapType = 'VALUE';
                option.dictItems = r.dictConfig.items.map((d) => ({ key: d.key, label: d.label }));
            }
            return option;
        });
    }
    if (item.protocol === 'S7') {
        return (item.config.areas ?? []).map((area) => ({ value: area.id, label: area.name }));
    }
    return protocolPointOptions(item);
}

interface AlertRuleFormValues {
    id?: string;
    name: string;
    device_id: string;
    severity: Alert.Severity;
    conditions: Alert.Condition[];
    logic: 'and' | 'or';
    silence_duration: number;
    recovery_condition: string;
    recovery_wait_seconds: number;
    status: 'enabled' | 'disabled';
    remark?: string;
}
interface AlertRuleFormModalProps {
    open: boolean;
    editing: Alert.RuleItem | null;
    saveMutation: UseMutationResult<
        void,
        Error,
        Alert.RuleDto & {
            id?: string;
        },
        unknown
    >;
    onClose: () => void;
    afterClose?: () => void;
}
export function AlertRuleFormModal({
    open,
    editing,
    saveMutation,
    onClose,
    afterClose,
}: AlertRuleFormModalProps) {
    const [form] = useForm<AlertRuleFormValues>();
    const [conditions, setConditions] = useState<EditableCondition[]>([]);
    const [protocolType, setProtocolType] = useState<ProtocolType | ''>('');
    const prevOpenRef = useRef(false);
    const protocolTouchedRef = useRef(false);
    // 获取带协议类型的设备列表（useMemo 稳定引用，避免 ?? [] 每次创建新数组）
    const { data: deviceStaticData } = useDeviceConfigurationList({ enabled: open });
    const allDevices = useMemo(() => deviceStaticData?.list ?? [], [deviceStaticData?.list]);
    // 按协议类型过滤设备选项
    const filteredDevices = useMemo(
        () =>
            protocolType ? allDevices.filter((d) => d.protocol_type === protocolType) : allDevices,
        [allDevices, protocolType]
    );
    // 监听选中的设备 ID
    const selectedDeviceId = useWatch('device_id', form);
    // 从设备静态数据中获取协议配置 ID
    const selectedDevice = allDevices.find((d) => d.id === selectedDeviceId);
    const protocolConfigId = selectedDevice?.protocol_config_id;
    const { data: protocolConfig, isLoading: isLoadingConfig } = useProtocolConfigDetail(
        protocolConfigId,
        { enabled: open && Boolean(protocolConfigId) }
    );
    // 从协议配置中提取要素选项
    const elementOptions = useMemo(
        () =>
            protocolConfig?.config ? protocolElementOptions(protocolConfig) : EMPTY_ELEMENT_OPTIONS,
        [protocolConfig]
    );
    // 仅在弹窗打开边沿初始化一次，避免 allDevices 刷新把编辑中的字段和条件冲回旧值。
    useEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        protocolTouchedRef.current = false;
        if (editing) {
            const editDevice = allDevices.find((d) => d.id === editing.device_id);
            setProtocolType(editDevice?.protocol_type || '');
            form.resetFields();
            form.setFieldsValue({
                id: editing.id,
                name: editing.name,
                device_id: editing.device_id,
                severity: editing.severity,
                logic: editing.logic,
                silence_duration: editing.silence_duration,
                recovery_condition: editing.recovery_condition,
                recovery_wait_seconds: editing.recovery_wait_seconds,
                status: editing.status,
                remark: editing.remark ?? '',
            });
            setConditions((editing.conditions || []).map(editableCondition));
        } else {
            form.resetFields();
            form.setFieldsValue({
                severity: 'warning',
                logic: 'and',
                silence_duration: 300,
                recovery_condition: 'reverse',
                recovery_wait_seconds: 60,
                status: 'enabled',
            });
            setConditions([]);
            setProtocolType('');
        }
    }, [open, editing, form, allDevices]);
    // 若编辑打开时设备列表尚未返回，加载完成后只补全协议筛选，不触碰表单值与条件。
    useEffect(() => {
        if (!open || !editing || protocolTouchedRef.current || protocolType) return;
        const editDevice = allDevices.find((d) => d.id === editing.device_id);
        if (editDevice?.protocol_type) {
            setProtocolType(editDevice.protocol_type);
        }
    }, [allDevices, editing, open, protocolType]);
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
    const onFinish = (values: AlertRuleFormValues) => {
        saveMutation.mutate(
            {
                ...values,
                conditions: conditions.map(({ _key: _unused, ...condition }) => condition),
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
            title={editing ? '编辑规则' : '新建规则'}
            onCancel={onClose}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={saveMutation.isPending}
            destroyOnHidden
        >
            <Form<AlertRuleFormValues> form={form} onFinish={onFinish}>
                <Field name="id" hidden>
                    <Input />
                </Field>

                <Field
                    label="规则名称"
                    name="name"
                    rules={[{ required: true, message: '请输入规则名称' }]}
                >
                    <Input placeholder="如：水位超高告警" />
                </Field>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-[160px_minmax(0,1fr)]">
                    <Field label="协议类型">
                        <Select
                            value={protocolType || undefined}
                            onChange={(v) => {
                                protocolTouchedRef.current = true;
                                setProtocolType(v ?? '');
                                form.setFieldValue('device_id', undefined);
                            }}
                            allowClear
                            placeholder="全部协议"
                            options={PROTOCOL_TYPE_OPTIONS}
                        />
                    </Field>

                    <Field
                        label="关联设备"
                        name="device_id"
                        rules={[{ required: true, message: '请选择关联设备' }]}
                    >
                        <Select
                            showSearch
                            placeholder="搜索并选择设备"
                            options={filteredDevices.map((d) => ({ label: d.name, value: d.id }))}
                        />
                    </Field>
                </div>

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
                            {isLoadingConfig && selectedDeviceId && (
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
                            暂无条件，请点击"添加条件"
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

                    <Field label="状态" name="status">
                        <Select
                            options={[
                                { value: 'enabled', label: '启用' },
                                { value: 'disabled', label: '禁用' },
                            ]}
                        />
                    </Field>
                </div>

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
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

                    <Field label="恢复等待" name="recovery_wait_seconds">
                        <NumberInput min={0} max={86400} suffix="秒" className="w-full" />
                    </Field>
                </div>

                <Field label="备注" name="remark">
                    <TextArea rows={2} placeholder="可选备注" />
                </Field>
            </Form>
        </FormModal>
    );
}
