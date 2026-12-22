import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { AutoComplete, Select } from '@/components/ui/select';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import type { ProtocolConfigItem } from '../protocol.types';
import { PointAccessFields } from '../shared/point_access_fields';
import { useFilterableGroupOptions } from '../shared/point_groups';
import type { ExternalIoHardwareModel, ExternalIoPoint } from './external_io.types';
import { externalIoAvailableChannels } from './hardware.service';

interface ExternalIoPointModalProps {
    open: boolean;
    pointType?: ProtocolConfigItem<'ExternalIO'>;
    pointSeed?: ExternalIoPoint;
    hardwareModels: ExternalIoHardwareModel[];
    saving: boolean;
    savePoints: (
        target: ProtocolConfigItem<'ExternalIO'>,
        points: ExternalIoPoint[]
    ) => Promise<void>;
    onCancel: () => void;
    afterClose: () => void;
}

export function ExternalIoPointModal({
    open: pointOpen,
    pointType,
    pointSeed,
    hardwareModels,
    saving,
    savePoints,
    onCancel,
    afterClose,
}: ExternalIoPointModalProps) {
    const editingPointId = pointSeed?.id;
    const [pointForm] = useForm<ExternalIoPoint>();
    const prevPointOpen = useRef(false);
    const selectedKind = useWatch('kind', pointForm);
    const pointConfig = pointType?.config;
    const groupNames = useMemo(
        () => [
            ...new Set(
                (pointConfig?.points ?? [])
                    .map((point) => normalizeGroupName(point.group))
                    .filter(Boolean)
            ),
        ],
        [pointConfig?.points]
    );
    const groupOptions = useFilterableGroupOptions(groupNames);
    const pointHardware = hardwareModels.find((item) => item.model === pointConfig?.edgeNodeModel);
    const availableChannels = useMemo(
        () => externalIoAvailableChannels(pointHardware, pointConfig?.points ?? [], editingPointId),
        [pointHardware, pointConfig?.points, editingPointId]
    );
    const availableKinds = [...new Set(availableChannels.map((channel) => channel.kind))];
    useLayoutEffect(() => {
        if (pointOpen && !prevPointOpen.current) {
            pointForm.resetFields();
            pointForm.setFieldsValue(
                pointSeed ?? {
                    id: createUuid(),
                    name: '',
                    kind: availableChannels[0]?.kind ?? 'DI',
                    channel: availableChannels[0]?.channel ?? '',
                    visible: true,
                }
            );
        }
        prevPointOpen.current = pointOpen;
    }, [pointOpen, pointSeed, availableChannels, pointForm]);
    return (
        <FormModal
            open={pointOpen}
            title={editingPointId ? '编辑外部 IO 点位' : '新增外部 IO 点位'}
            onCancel={onCancel}
            afterClose={() => {
                afterClose();
                pointForm.resetFields();
            }}
            onOk={() => pointForm.submit()}
            confirmLoading={saving}
        >
            <Form
                name="external-io-point"
                form={pointForm}
                onFinish={async (values) => {
                    if (
                        !pointType ||
                        !availableChannels.some(
                            (channel) =>
                                channel.kind === values.kind && channel.channel === values.channel
                        )
                    ) {
                        pointForm.setFields([
                            {
                                name: 'channel',
                                errors: ['该通道不受型号支持或已被其他点位使用'],
                            },
                        ]);
                        return;
                    }
                    const previous = pointConfig?.points ?? [];
                    const oldPoint = previous.find((item) => item.id === editingPointId);
                    const point = {
                        ...values,
                        group: normalizeGroupName(values.group) || undefined,
                        unit:
                            values.kind === 'AI'
                                ? oldPoint?.kind === 'AI'
                                    ? oldPoint.unit || 'uA'
                                    : 'mA'
                                : '',
                    };
                    await savePoints(
                        pointType,
                        editingPointId
                            ? previous.map((item) => (item.id === editingPointId ? point : item))
                            : [...previous, point]
                    );
                    onCancel();
                }}
            >
                <Field name="id" hidden>
                    <Input />
                </Field>
                <Field
                    name="name"
                    label="点位名称"
                    rules={[{ required: true, whitespace: true, max: 100 }]}
                >
                    <Input maxLength={100} />
                </Field>
                <Field name="group" label="分组" tooltip="留空归入未分组">
                    <AutoComplete
                        allowClear
                        options={groupOptions.options}
                        placeholder="例如：基础信息、告警、控制"
                        filterOption={false}
                        onOpenChange={groupOptions.onOpenChange}
                        onSearch={groupOptions.onSearch}
                    />
                </Field>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field
                        name="kind"
                        label="IO 类型"
                        rules={[{ required: true }]}
                        tooltip={
                            selectedKind === 'AI'
                                ? 'ECM30 AI 量程为 4～20 mA；新增点位以 mA 采集，旧版点位保留原单位。'
                                : selectedKind === 'DO'
                                  ? 'DO 为布尔输出，可在设备管理中控制。'
                                  : 'DI 为布尔输入，只读采集。'
                        }
                    >
                        <Select
                            options={availableKinds.map((kind) => ({
                                value: kind,
                                label: kind,
                            }))}
                            onChange={(kind) =>
                                pointForm.setFieldValue(
                                    'channel',
                                    availableChannels.find((channel) => channel.kind === kind)
                                        ?.channel
                                )
                            }
                        />
                    </Field>
                    <Field
                        name="channel"
                        label="物理通道"
                        rules={[{ required: true, message: '请选择通道' }]}
                    >
                        <Select
                            options={availableChannels
                                .filter((channel) => channel.kind === selectedKind)
                                .map((channel) => ({
                                    value: channel.channel,
                                    label: channel.channel.toUpperCase(),
                                }))}
                        />
                    </Field>
                </div>
                <PointAccessFields initialVisible />
            </Form>
        </FormModal>
    );
}
