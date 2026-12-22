import { toast } from '@heroui/react/toast';
import { useEffect, useLayoutEffect, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { Notice } from '@/components/ui/feedback';
import { Form, useForm, useWatch } from '@/components/ui/form';
import { PageTabs } from '@/components/ui/tabs';
import { getDeviceTypeBasicFormValues } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_CAPABILITIES } from '../shared/device_type.defaults';
import type { DeviceTypeBasicFormValues } from '../shared/device_type.types';
import { DeviceTypeBasicSettings } from '../shared/device_type_settings';
import { CommandFields } from './command_fields';
import { compileMqttTemplate } from './compile.schema';
import type { MqttEditorSeed, MqttTemplateDraft } from './editor.types';
import type { MqttCommandMessage, MqttConfig, MqttPoint } from './mqtt.types';
import { EMPTY_MQTT_POINTS } from './point';
import { PointFields } from './point_fields';
import { PropertyFields } from './property_fields';
import { ReportFields } from './report_fields';
import { usePayloadPreview } from './use_payload_preview';

const EMPTY_MQTT_COMMANDS: MqttCommandMessage[] = [];

const EMPTY_MQTT_PROPERTIES: NonNullable<MqttTemplateDraft['parameters']> = [];

interface MqttEditorModalProps {
    open: boolean;
    seed?: MqttEditorSeed;
    canEdit: boolean;
    saving: boolean;
    onCancel: () => void;
    afterClose: () => void;
    onSave: (payload: {
        id?: string;
        name: string;
        enabled: boolean;
        remark?: string;
        config: MqttConfig;
    }) => Promise<void>;
}

export function MqttEditorModal({
    open,
    seed,
    canEdit,
    saving,
    onCancel,
    afterClose,
    onSave,
}: MqttEditorModalProps) {
    const [tab, setTab] = useState('points');
    const [expandedPoints, setExpandedPoints] = useState<string[]>([]);
    const [form] = useForm<MqttTemplateDraft & DeviceTypeBasicFormValues>();
    const prevOpen = useRef(false);
    const points: MqttPoint[] = useWatch('points', { form, preserve: true }) ?? EMPTY_MQTT_POINTS;
    const commands: MqttCommandMessage[] =
        useWatch('commands', { form, preserve: true }) ?? EMPTY_MQTT_COMMANDS;
    const properties: NonNullable<MqttTemplateDraft['parameters']> =
        useWatch('parameters', { form, preserve: true }) ?? EMPTY_MQTT_PROPERTIES;
    const [formError, setFormError] = useState('');
    const editor = useRef<HTMLDivElement>(null);
    const compile = () => {
        const compiled = compileMqttTemplate(form.getFieldsValue(true));
        form.setFieldValue('points', compiled.points);
        setFormError('');
        return compiled;
    };
    const { invalidatePreview, previewPanel } = usePayloadPreview(compile);
    useEffect(() => {
        if (formError) editor.current?.parentElement?.scrollTo({ top: 0 });
    }, [formError]);

    useLayoutEffect(() => {
        if (open && !prevOpen.current && seed) {
            invalidatePreview();
            setFormError('');
            setTab(seed.initialTab);
            setExpandedPoints(seed.pointId ? [seed.pointId] : []);
            form.resetFields();
            form.setFieldsValue({
                ...seed.draft,
                ...getDeviceTypeBasicFormValues('MQTT', seed.editing),
            });
        }
        prevOpen.current = open;
    }, [open, seed, form, invalidatePreview]);

    const validateMessages = () => {
        try {
            compile();
            toast.success('属性引用与消息配置校验通过');
        } catch (error) {
            setFormError(error instanceof Error ? error.message : '模板无效');
        }
    };

    const submit = async () => {
        try {
            await form.validateFields();
        } catch {
            setFormError('请检查配置名称和点位属性。');
            return;
        }
        let compiled: MqttConfig;
        try {
            compiled = compile();
        } catch (error) {
            setFormError(error instanceof Error ? error.message : '模板无效');
            return;
        }
        const values = form.getFieldsValue(true);
        try {
            await onSave({
                id: seed?.editing?.id,
                name: values.name,
                enabled: values.enabled,
                remark: values.remark,
                config: compiled,
            });
        } catch {
            // 保存错误由统一 mutation 提示，保留当前编辑内容。
        }
    };

    const messageProps = { points, properties, disabled: !canEdit || saving, validateMessages };
    return (
        <FormModal
            open={open}
            width={880}
            title={seed?.editing ? '编辑 MQTT 设备类型' : '新增 MQTT 设备类型'}
            onCancel={onCancel}
            afterClose={() => {
                invalidatePreview();
                setFormError('');
                setExpandedPoints([]);
                form.resetFields();
                afterClose();
            }}
            onOk={submit}
            confirmLoading={saving}
            afterOpenChange={(visible) => {
                if (visible) editor.current?.parentElement?.scrollTo({ top: 0 });
            }}
        >
            <div ref={editor}>
                <Form
                    form={form}
                    onValuesChange={() => {
                        invalidatePreview();
                        setFormError('');
                    }}
                >
                    {formError && (
                        <Notice type="error" showIcon title={formError} className="mb-3" />
                    )}
                    <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.MQTT} />
                    <PageTabs
                        activeKey={tab}
                        onChange={(key) => {
                            setTab(key);
                            editor.current?.parentElement?.scrollTo({ top: 0 });
                        }}
                        items={[
                            {
                                key: 'points',
                                label: (
                                    <span className="inline-flex items-center gap-1">
                                        设备属性（{points.length}）
                                        <HelpTip title="先定义属性，再在上报或控制消息中引用。属性可以仅用于控制；修改模板不会删除属性。" />
                                    </span>
                                ),
                                forceRender: true,
                                children: (
                                    <>
                                        <PointFields
                                            points={points}
                                            expandedPoints={expandedPoints}
                                            setExpandedPoints={setExpandedPoints}
                                            invalidatePreview={invalidatePreview}
                                        />
                                        <PropertyFields properties={properties} />
                                    </>
                                ),
                            },
                            {
                                key: 'report',
                                label: '上报消息',
                                forceRender: true,
                                children: (
                                    <>
                                        <ReportFields
                                            {...messageProps}
                                            invalidatePreview={invalidatePreview}
                                        />
                                        {previewPanel}
                                    </>
                                ),
                            },
                            {
                                key: 'commands',
                                label: (
                                    <span className="inline-flex items-center gap-1">
                                        控制消息（{commands.length}）
                                        <HelpTip title="可配置多种控制消息，下发时选择一种。每条消息独立选择必填控制点，选填属性未填写时省略对应的 JSON 字段。" />
                                    </span>
                                ),
                                forceRender: true,
                                children: <CommandFields {...messageProps} commands={commands} />,
                            },
                        ]}
                    />
                </Form>
            </div>
        </FormModal>
    );
}
