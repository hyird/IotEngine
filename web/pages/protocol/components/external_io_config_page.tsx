import {
    Alert,
    AutoComplete,
    Button,
    Divider,
    Empty,
    Form,
    Input,
    Popconfirm,
    Select,
    Space,
    Tag,
} from 'antd';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import {
    buildDeviceTypeBasicConfig,
    externalIoAvailableChannels,
    getDeviceTypeBasicFormValues,
    useExternalIoModels,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    type DeviceTypeBasicFormValues,
    type ExternalIoConfig,
    type ExternalIoPoint,
    type Protocol,
} from '../protocol.types';
import { PointAccessFields } from './point_access_fields';
import {
    DeviceTypeBasicSettings,
    PointCard,
    ProtocolConfigLayout,
    ProtocolPointsCards,
    useFilterableGroupOptions,
    useProtocolConfigShell,
} from './protocol_config_layout';

export function ExternalIoConfigPage() {
    const shell = useProtocolConfigShell('ExternalIO');
    const [open, setOpen] = useState(false);
    const [pointOpen, setPointOpen] = useState(false);
    const {
        data: hardwareModels = [],
        isLoading: loadingModels,
        error: modelsError,
        refetch: refetchHardware,
    } = useExternalIoModels(shell.canQuery);
    const [editing, setEditing] = useState<Protocol.ItemFor<'ExternalIO'>>();
    const [pointTypeId, setPointTypeId] = useState<string>();
    const [editingPointId, setEditingPointId] = useState<string>();
    const [pointSeed, setPointSeed] = useState<ExternalIoPoint>();
    const [form] = Form.useForm<DeviceTypeBasicFormValues & { edgeNodeModel: string }>();
    const [pointForm] = Form.useForm<ExternalIoPoint>();
    const prevOpen = useRef(false);
    const prevPointOpen = useRef(false);
    const selectedModel = Form.useWatch('edgeNodeModel', form);
    const selectedKind = Form.useWatch('kind', pointForm);
    const selectedHardware = hardwareModels.find((item) => item.model === selectedModel);
    const config = shell.activeType?.config;
    const points = config?.points ?? [];
    const hardware = hardwareModels.find((item) => item.model === config?.edgeNodeModel);
    const pointType = shell.types.find((item) => item.id === pointTypeId);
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
    const availableChannels = externalIoAvailableChannels(
        pointHardware,
        pointConfig?.points ?? [],
        editingPointId
    );
    const availableKinds = [...new Set(availableChannels.map((channel) => channel.kind))];

    useLayoutEffect(() => {
        if (open && !prevOpen.current) {
            form.resetFields();
            form.setFieldsValue({
                ...getDeviceTypeBasicFormValues('ExternalIO', editing),
                edgeNodeModel: editing?.config.edgeNodeModel,
            });
        }
        prevOpen.current = open;
    }, [open, editing, form]);

    useLayoutEffect(() => {
        if (pointOpen && !prevPointOpen.current) {
            pointForm.resetFields();
            const targetHardware = hardwareModels.find(
                (item) => item.model === pointConfig?.edgeNodeModel
            );
            const channels = externalIoAvailableChannels(
                targetHardware,
                pointConfig?.points ?? [],
                editingPointId
            );
            pointForm.setFieldsValue(
                pointSeed ?? {
                    id: createUuid(),
                    name: '',
                    kind: channels[0]?.kind ?? 'DI',
                    channel: channels[0]?.channel ?? '',
                    visible: true,
                }
            );
        }
        prevPointOpen.current = pointOpen;
    }, [pointOpen, pointSeed, pointConfig, editingPointId, hardwareModels, pointForm]);

    const show = (item?: Protocol.ItemFor<'ExternalIO'>) => {
        setEditing(item);
        setOpen(true);
    };

    const showPoint = (point?: ExternalIoPoint) => {
        if (!shell.activeType) return;
        const channels = externalIoAvailableChannels(hardware, points, point?.id);
        if (!channels.length) return;
        setPointTypeId(shell.activeType.id);
        setEditingPointId(point?.id);
        setPointSeed(point);
        setPointOpen(true);
    };

    const savePoints = async (
        target: Protocol.ItemFor<'ExternalIO'>,
        nextPoints: ExternalIoPoint[]
    ) => {
        await shell.saveMutation.mutateAsync({
            id: target.id,
            config: { ...target.config, points: nextPoints },
        });
    };

    return (
        <ProtocolConfigLayout
            shell={shell}
            title="外部 IO 配置"
            typeSummary={(item) =>
                `${item.config.edgeNodeModel ?? '未选择型号'} · ${item.config.points?.length ?? 0} 个点位`
            }
            onCreateType={() => show()}
            onEditType={show}
            heading={
                <Space wrap>
                    <span>点位配置</span>
                    <Tag>{config?.edgeNodeModel ?? '未选择型号'}</Tag>
                    {hardware &&
                        ['DI', 'DO', 'AI'].map((kind) => (
                            <Tag key={kind}>
                                {kind}{' '}
                                {
                                    hardware.channels.filter((channel) => channel.kind === kind)
                                        .length
                                }{' '}
                                路
                            </Tag>
                        ))}
                </Space>
            }
            actions={
                shell.canEdit && (
                    <Button
                        type="primary"
                        disabled={
                            !externalIoAvailableChannels(hardware, points).length ||
                            shell.saveMutation.isPending
                        }
                        onClick={() => showPoint()}
                    >
                        新增点位
                    </Button>
                )
            }
            body={(editDerived) => (
                <div className="space-y-4">
                    {modelsError && (
                        <Alert
                            type="error"
                            showIcon
                            title="边缘节点型号加载失败"
                            action={
                                <Button size="small" onClick={() => void refetchHardware()}>
                                    重试
                                </Button>
                            }
                        />
                    )}
                    <ProtocolPointsCards<ExternalIoPoint>
                        shell={shell}
                        nativeKey="points"
                        editDerived={editDerived}
                        nativePoints={points}
                        minItemWidth={240}
                        empty={<Empty description="暂无点位，点击右上角新增点位" />}
                        renderNative={(point, dragHandle) => (
                            <PointCard
                                name={point.name}
                                subtitle={`物理通道 ${point.channel.toUpperCase()}`}
                                dragHandle={dragHandle}
                                actions={
                                    shell.canEdit && (
                                        <>
                                            <Button
                                                type="link"
                                                size="small"
                                                disabled={!hardware || shell.saveMutation.isPending}
                                                onClick={() => showPoint(point)}
                                            >
                                                编辑
                                            </Button>
                                            <Popconfirm
                                                title="删除此点位？"
                                                onConfirm={() =>
                                                    shell.activeType &&
                                                    savePoints(
                                                        shell.activeType,
                                                        points.filter(
                                                            (item) => item.id !== point.id
                                                        )
                                                    )
                                                }
                                            >
                                                <Button
                                                    type="link"
                                                    size="small"
                                                    danger
                                                    disabled={shell.saveMutation.isPending}
                                                >
                                                    删除
                                                </Button>
                                            </Popconfirm>
                                        </>
                                    )
                                }
                                tags={
                                    <>
                                        <Tag color="blue">{point.kind}</Tag>
                                        {point.kind === 'DO' ? (
                                            <Tag color="orange">读写</Tag>
                                        ) : (
                                            <Tag>只读</Tag>
                                        )}
                                        {point.kind === 'AI' ? (
                                            <Tag>{point.unit || 'uA'}</Tag>
                                        ) : null}
                                        {point.visible === false ? <Tag>隐藏</Tag> : null}
                                    </>
                                }
                            />
                        )}
                    />
                </div>
            )}
        >
            <FormModal
                open={open}
                title={editing ? '编辑外部 IO 配置' : '新增外部 IO 配置'}
                onCancel={() => setOpen(false)}
                afterClose={() => {
                    setEditing(undefined);
                    form.resetFields();
                }}
                onOk={() => form.submit()}
                confirmLoading={shell.saveMutation.isPending}
            >
                <Form
                    name="external-io-config"
                    form={form}
                    layout="vertical"
                    onFinish={async (values) => {
                        if (!hardwareModels.some((item) => item.model === values.edgeNodeModel)) {
                            form.setFields([
                                { name: 'edgeNodeModel', errors: ['请选择受支持的边缘节点型号'] },
                            ]);
                            return;
                        }
                        const previous = editing?.config as ExternalIoConfig | undefined;
                        await shell.saveMutation.mutateAsync({
                            id: editing?.id,
                            protocol: 'ExternalIO',
                            name: values.name,
                            enabled: values.enabled,
                            remark: values.remark,
                            config: {
                                points: [],
                                ...previous,
                                ...buildDeviceTypeBasicConfig('ExternalIO', values),
                                edgeNodeModel: values.edgeNodeModel,
                            },
                        });
                        setOpen(false);
                        const refreshed = await shell.refetch();
                        shell.selectType(
                            editing?.id ??
                                refreshed.data?.find((item) => item.name === values.name)?.id
                        );
                    }}
                >
                    <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.ExternalIO} />
                    <Divider titlePlacement="start" plain className="!my-4">
                        协议参数
                    </Divider>
                    <Form.Item
                        name="edgeNodeModel"
                        label="边缘节点型号"
                        rules={[{ required: true, message: '请选择边缘节点型号' }]}
                        tooltip={
                            editing?.config.points.length
                                ? '已有点位时型号固定；如需其他型号，请新增方案。'
                                : '型号决定 IO 类型和通道数量，保存后在右侧添加点位。'
                        }
                    >
                        <Select
                            loading={loadingModels}
                            disabled={Boolean(editing?.config.points.length)}
                            placeholder="请选择边缘节点型号"
                            options={hardwareModels.map((item) => ({
                                value: item.model,
                                label: item.model,
                            }))}
                        />
                    </Form.Item>
                    {selectedHardware && (
                        <Space wrap>
                            {['DI', 'DO', 'AI'].map((kind) => (
                                <Tag key={kind}>
                                    {kind}{' '}
                                    {
                                        selectedHardware.channels.filter(
                                            (channel) => channel.kind === kind
                                        ).length
                                    }{' '}
                                    路
                                </Tag>
                            ))}
                        </Space>
                    )}
                    {modelsError && (
                        <Alert type="error" showIcon title="边缘节点型号加载失败，请重试。" />
                    )}
                </Form>
            </FormModal>
            <FormModal
                open={pointOpen}
                title={editingPointId ? '编辑外部 IO 点位' : '新增外部 IO 点位'}
                onCancel={() => setPointOpen(false)}
                afterClose={() => {
                    setPointTypeId(undefined);
                    setEditingPointId(undefined);
                    setPointSeed(undefined);
                    pointForm.resetFields();
                }}
                onOk={() => pointForm.submit()}
                confirmLoading={shell.saveMutation.isPending}
            >
                <Form
                    name="external-io-point"
                    form={pointForm}
                    layout="vertical"
                    onFinish={async (values) => {
                        if (
                            !pointType ||
                            !availableChannels.some(
                                (channel) =>
                                    channel.kind === values.kind &&
                                    channel.channel === values.channel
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
                                ? previous.map((item) =>
                                      item.id === editingPointId ? point : item
                                  )
                                : [...previous, point]
                        );
                        setPointOpen(false);
                    }}
                >
                    <Form.Item name="id" hidden>
                        <Input />
                    </Form.Item>
                    <Form.Item
                        name="name"
                        label="点位名称"
                        rules={[{ required: true, whitespace: true, max: 100 }]}
                    >
                        <Input maxLength={100} />
                    </Form.Item>
                    <Form.Item name="group" label="分组" tooltip="留空归入未分组">
                        <AutoComplete
                            allowClear
                            options={groupOptions.options}
                            placeholder="例如：基础信息、告警、控制"
                            filterOption={false}
                            onOpenChange={groupOptions.onOpenChange}
                            onSearch={groupOptions.onSearch}
                        />
                    </Form.Item>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item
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
                        </Form.Item>
                        <Form.Item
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
                        </Form.Item>
                    </div>
                    <PointAccessFields initialVisible />
                </Form>
            </FormModal>
        </ProtocolConfigLayout>
    );
}

export default ExternalIoConfigPage;
