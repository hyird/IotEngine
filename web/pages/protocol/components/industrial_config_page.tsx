import {
    App,
    AutoComplete,
    Button,
    Divider,
    Empty,
    Form,
    Input,
    InputNumber,
    Popconfirm,
    Select,
    Space,
    Tag,
} from 'antd';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import { industrialConfigSchema } from '../protocol.schema';
import {
    buildDeviceTypeBasicConfig,
    getDeviceTypeBasicFormValues,
    useDlt645PointCreate,
    type useProtocolConfigSave,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_DEFAULTS,
    type DeviceTypeBasicFormValues,
    type IndustrialConfig,
    type IndustrialPoint,
    type IndustrialProtocol,
    type Protocol,
} from '../protocol.types';
import { PointAccessFields } from './point_access_fields';
import {
    ByteOrderOptions,
    DeviceTypeBasicSettings,
    PointCard,
    ProtocolConfigLayout,
    ProtocolPointsCards,
    useFilterableGroupOptions,
    useProtocolConfigShell,
} from './protocol_config_layout';

const EMPTY_INDUSTRIAL_POINTS: IndustrialPoint[] = [];

function defaultIndustrialConnection(protocol: IndustrialProtocol): IndustrialConfig['connection'] {
    if (protocol === 'MC') {
        return {
            frame: '3E',
            network: 0,
            station: 255,
            moduleIo: 1023,
            multidrop: 0,
            monitoringTimer: 16,
        };
    }
    if (protocol === 'FINS') {
        return {
            sourceNetwork: 0,
            sourceNode: 0,
            sourceUnit: 0,
            destinationNetwork: 0,
            destinationNode: 0,
            destinationUnit: 0,
        };
    }
    return {
        version: '2007',
        wakeupBytes: 4,
        writePassword: '',
        operatorCode: '',
    };
}

export function IndustrialConfigPage({ protocol }: { protocol: IndustrialProtocol }) {
    const shell = useProtocolConfigShell(protocol);
    const { activeType: active, canEdit, saveMutation: save, types } = shell;
    const { message } = App.useApp();
    const config = active?.config as IndustrialConfig | undefined;
    const [typeOpen, setTypeOpen] = useState(false);
    const [editingType, setEditingType] = useState<Protocol.Item>();
    const [pointOpen, setPointOpen] = useState(false);
    const [editingPoint, setEditingPoint] = useState<string>();
    const [pointSeed, setPointSeed] = useState<IndustrialPoint>();
    const [pointTypeId, setPointTypeId] = useState<string>();
    const [typeForm] = Form.useForm<
        DeviceTypeBasicFormValues & { config: Pick<IndustrialConfig, 'connection'> }
    >();
    const [pointForm] = Form.useForm<IndustrialPoint & { visible: boolean }>();
    const prevTypeOpen = useRef(false);
    const prevPointOpen = useRef(false);
    const create645Point = useDlt645PointCreate();
    const pointType = Form.useWatch('dataType', pointForm);
    const pointConfig = types.find((item) => item.id === pointTypeId)?.config as
        | IndustrialConfig
        | undefined;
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
    const label =
        protocol === 'MC' ? '三菱 MC / SLMP' : protocol === 'FINS' ? '欧姆龙 FINS' : 'DL/T645';
    const connectionFields: {
        name: keyof IndustrialConfig['connection'];
        label: string;
        max: number;
        min?: number;
    }[] =
        protocol === 'MC'
            ? [
                  { name: 'network', label: '网络号', max: 255 },
                  { name: 'station', label: '目标站号（本机 255）', max: 255 },
                  { name: 'moduleIo', label: '目标模块 I/O 号（十进制）', max: 65535 },
                  { name: 'multidrop', label: '多点站号', max: 255 },
                  {
                      name: 'monitoringTimer',
                      label: '监视定时器（每单位 250 ms）',
                      min: 1,
                      max: 65535,
                  },
              ]
            : protocol === 'FINS'
              ? [
                    { name: 'sourceNetwork', label: '源网络号', max: 127 },
                    { name: 'sourceNode', label: '源节点号（0 为自动分配）', max: 254 },
                    { name: 'sourceUnit', label: '源单元号', max: 255 },
                    { name: 'destinationNetwork', label: '目标网络号', max: 127 },
                    { name: 'destinationNode', label: '目标节点号（0 使用握手结果）', max: 254 },
                    { name: 'destinationUnit', label: '目标单元号', max: 255 },
                ]
              : [{ name: 'wakeupBytes', label: '唤醒字节数', max: 4 }];

    useLayoutEffect(() => {
        if (typeOpen && !prevTypeOpen.current) {
            typeForm.resetFields();
            typeForm.setFieldsValue({
                ...getDeviceTypeBasicFormValues(protocol, editingType),
                config: {
                    connection: editingType
                        ? (editingType.config as IndustrialConfig).connection
                        : defaultIndustrialConnection(protocol),
                },
            });
        }
        prevTypeOpen.current = typeOpen;
    }, [typeOpen, editingType, protocol, typeForm]);

    useLayoutEffect(() => {
        if (pointOpen && !prevPointOpen.current) {
            pointForm.resetFields();
            const targetConfig = types.find((item) => item.id === pointTypeId)?.config as
                | IndustrialConfig
                | undefined;
            pointForm.setFieldsValue(
                pointSeed ??
                    ({
                        ...(protocol === 'DLT645' ? {} : { id: createUuid() }),
                        name: '',
                        dataType: protocol === 'DLT645' ? 'BCD' : 'UINT16',
                        writable: false,
                        ...(protocol === 'DLT645'
                            ? {
                                  identifier:
                                      targetConfig?.connection.version === '1997'
                                          ? '9010'
                                          : '00000000',
                                  length: 4,
                                  digits: 2,
                              }
                            : {
                                  area: 'D',
                                  address: 0,
                                  bit: 0,
                                  byteOrder: protocol === 'MC' ? 'LITTLE_ENDIAN' : 'BIG_ENDIAN',
                                  decimals: -1,
                              }),
                    } as IndustrialPoint)
            );
            pointForm.setFieldValue(
                'visible',
                !pointSeed || targetConfig?.pointVisibility?.[pointSeed.id] !== false
            );
        }
        prevPointOpen.current = pointOpen;
    }, [pointOpen, pointSeed, pointTypeId, protocol, types, pointForm]);

    const openType = (item?: Protocol.Item) => {
        setEditingType(item);
        setTypeOpen(true);
    };

    const saveConfig = async (next: IndustrialConfig, item = active) => {
        if (!item) return false;
        const validation = industrialConfigSchema(protocol).safeParse(next);
        if (!validation.success) {
            message.error(validation.error.issues[0].message);
            return false;
        }
        await save.mutateAsync({ id: item.id, protocol, config: next });
        return true;
    };

    const openPoint = (point?: IndustrialPoint) => {
        setPointTypeId(active?.id);
        setEditingPoint(point?.id);
        setPointSeed(point);
        setPointOpen(true);
    };

    const writableCount = config?.points.filter((point) => point.writable).length ?? 0;

    return (
        <ProtocolConfigLayout
            shell={shell}
            title={`${label}配置`}
            typeSummary={(item) => `${(item.config as IndustrialConfig).points?.length ?? 0}个点位`}
            onCreateType={() => openType()}
            onEditType={openType}
            heading={
                <Space size={4} wrap>
                    <span>点位配置</span>
                    <Tag>
                        {protocol === 'MC'
                            ? `${config?.connection.frame ?? '3E'} 帧`
                            : protocol === 'DLT645'
                              ? `DL/T645-${config?.connection.version ?? '2007'}`
                              : 'FINS/TCP'}
                    </Tag>
                    <Tag>
                        间隔 {config?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}s
                    </Tag>
                    <Tag color="blue">{config?.points.length ?? 0} 个点位</Tag>
                    {writableCount > 0 && <Tag color="orange">{writableCount} 个可写</Tag>}
                </Space>
            }
            actions={
                canEdit && (
                    <Button type="primary" onClick={() => openPoint()}>
                        新增点位
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards<IndustrialPoint>
                    shell={shell}
                    nativeKey="points"
                    editDerived={editDerived}
                    nativePoints={config?.points ?? EMPTY_INDUSTRIAL_POINTS}
                    minItemWidth={240}
                    empty={<Empty description="暂无点位，点击右上角新增点位" />}
                    renderNative={(point, dragHandle) => (
                        <PointCard
                            name={point.name}
                            subtitle={
                                protocol === 'DLT645'
                                    ? `数据标识 ${point.identifier}`
                                    : `地址 ${point.area}${point.address}${protocol === 'FINS' && point.dataType === 'BOOL' ? `.${point.bit ?? 0}` : ''}`
                            }
                            dragHandle={dragHandle}
                            actions={
                                canEdit && (
                                    <>
                                        <Button
                                            type="link"
                                            size="small"
                                            onClick={() => openPoint(point)}
                                        >
                                            编辑
                                        </Button>
                                        <Popconfirm
                                            title="删除此点位？"
                                            onConfirm={() =>
                                                config &&
                                                saveConfig({
                                                    ...config,
                                                    points: config.points.filter(
                                                        (item) => item.id !== point.id
                                                    ),
                                                })
                                            }
                                        >
                                            <Button type="link" size="small" danger>
                                                删除
                                            </Button>
                                        </Popconfirm>
                                    </>
                                )
                            }
                            tags={
                                <>
                                    <Tag color="geekblue">{point.dataType}</Tag>
                                    {point.writable ? (
                                        <Tag color="orange">读写</Tag>
                                    ) : (
                                        <Tag>只读</Tag>
                                    )}
                                    {point.unit ? <Tag>{point.unit}</Tag> : null}
                                    {protocol === 'DLT645' ? <Tag>{point.length} 字节</Tag> : null}
                                </>
                            }
                            note={protocol === 'DLT645' ? undefined : `点位标识 ${point.id}`}
                        />
                    )}
                />
            )}
        >
            <FormModal
                open={typeOpen}
                title={`${editingType ? '编辑' : '新增'}${label}设备类型`}
                onCancel={() => setTypeOpen(false)}
                afterClose={() => {
                    setEditingType(undefined);
                    typeForm.resetFields();
                }}
                confirmLoading={save.isPending}
                onOk={async () => {
                    const values = await typeForm.validateFields();
                    const next: IndustrialConfig = {
                        ...values.config,
                        ...buildDeviceTypeBasicConfig(protocol, values),
                        points: (editingType?.config as IndustrialConfig | undefined)?.points ?? [],
                    };
                    const validation = industrialConfigSchema(protocol).safeParse(next);
                    if (!validation.success) {
                        message.error(validation.error.issues[0].message);
                        return;
                    }
                    await save.mutateAsync({
                        protocol,
                        id: editingType?.id,
                        name: values.name,
                        enabled: values.enabled,
                        remark: values.remark,
                        config: next,
                    });
                    setTypeOpen(false);
                }}
            >
                <Form name={`industrial-type-${protocol}`} form={typeForm} layout="vertical">
                    <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES[protocol]} />
                    <Divider titlePlacement="start" plain className="!my-4">
                        连接参数
                    </Divider>
                    {protocol === 'MC' && (
                        <Form.Item name={['config', 'connection', 'frame']} label="二进制帧格式">
                            <Select
                                options={[
                                    { value: '3E', label: '3E' },
                                    { value: '4E', label: '4E（带事务号）' },
                                ]}
                            />
                        </Form.Item>
                    )}
                    {protocol === 'DLT645' && (
                        <Form.Item name={['config', 'connection', 'version']} label="协议版本">
                            <Select
                                options={[
                                    { value: '2007', label: 'DL/T645-2007' },
                                    { value: '1997', label: 'DL/T645-1997' },
                                ]}
                            />
                        </Form.Item>
                    )}
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        {connectionFields.map((field) => (
                            <Form.Item
                                key={field.name}
                                name={['config', 'connection', field.name]}
                                label={field.label}
                                rules={[{ required: true }]}
                            >
                                <InputNumber
                                    className="w-full"
                                    min={field.min ?? 0}
                                    max={field.max}
                                    precision={0}
                                />
                            </Form.Item>
                        ))}
                    </div>
                    {protocol === 'DLT645' && (
                        <>
                            <Form.Item
                                name={['config', 'connection', 'writePassword']}
                                label="写入认证（权限字节＋密码，按报文字节顺序）"
                                tooltip="只读采集可留空；配置可写点位时需填写。"
                            >
                                <Input.Password maxLength={8} autoComplete="new-password" />
                            </Form.Item>
                            <Form.Item
                                name={['config', 'connection', 'operatorCode']}
                                label="操作者代码（2007 版写入需要，8 位 HEX）"
                            >
                                <Input maxLength={8} />
                            </Form.Item>
                        </>
                    )}
                </Form>
            </FormModal>
            <FormModal
                open={pointOpen}
                title={editingPoint ? '编辑点位' : '新增点位'}
                onCancel={() => setPointOpen(false)}
                afterClose={() => {
                    setEditingPoint(undefined);
                    setPointSeed(undefined);
                    setPointTypeId(undefined);
                    pointForm.resetFields();
                }}
                confirmLoading={save.isPending || create645Point.isPending}
                onOk={async () => {
                    const target = types.find((item) => item.id === pointTypeId);
                    if (!target) return;
                    const targetConfig = target.config as IndustrialConfig;
                    const { visible, ...values } = await pointForm.validateFields();
                    values.group = normalizeGroupName(values.group) || undefined;
                    if (protocol === 'DLT645' && !editingPoint) {
                        const { id: _id, ...point } = values;
                        await create645Point.mutateAsync({
                            id: target.id,
                            point: { ...point, visible },
                        });
                        setPointOpen(false);
                        return;
                    }
                    const point = {
                        ...values,
                        id: editingPoint ?? values.id,
                    };
                    const points = editingPoint
                        ? targetConfig.points.map((item) =>
                              item.id === editingPoint ? point : item
                          )
                        : [...targetConfig.points, point];
                    if (
                        await saveConfig(
                            {
                                ...targetConfig,
                                points,
                                pointVisibility: {
                                    ...targetConfig.pointVisibility,
                                    [point.id]: visible,
                                },
                            },
                            target
                        )
                    ) {
                        setPointOpen(false);
                    }
                }}
            >
                <Form name={`industrial-point-${protocol}`} form={pointForm} layout="vertical">
                    <Divider titlePlacement="start" plain className="!my-4">
                        基础信息
                    </Divider>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        {protocol !== 'DLT645' && (
                            <Form.Item
                                name="id"
                                label="点位标识"
                                className="sm:col-span-2"
                                rules={[{ required: true, max: 64 }]}
                            >
                                <Input disabled={Boolean(editingPoint)} />
                            </Form.Item>
                        )}
                        <Form.Item
                            name="name"
                            label="名称"
                            rules={[{ required: true, max: protocol === 'DLT645' ? 100 : 128 }]}
                        >
                            <Input />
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
                        <Form.Item name="unit" label="单位">
                            <Input />
                        </Form.Item>
                    </div>
                    <Divider titlePlacement="start" plain className="!my-4">
                        地址与数据解析
                    </Divider>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item name="dataType" label="数据类型" rules={[{ required: true }]}>
                            <Select
                                onChange={() => pointForm.setFieldValue('bit', 0)}
                                options={(protocol === 'DLT645'
                                    ? ['BCD', 'BCD_SIGNED', 'HEX']
                                    : [
                                          'BOOL',
                                          'INT16',
                                          'UINT16',
                                          'INT32',
                                          'UINT32',
                                          'FLOAT32',
                                          'INT64',
                                          'UINT64',
                                          'DOUBLE',
                                      ]
                                ).map((value) => ({ value, label: value }))}
                            />
                        </Form.Item>
                        {protocol === 'DLT645' ? (
                            <>
                                <Form.Item
                                    name="identifier"
                                    label="数据标识 DI（高字节在前）"
                                    rules={[{ required: true }]}
                                >
                                    <Input
                                        maxLength={config?.connection.version === '1997' ? 4 : 8}
                                    />
                                </Form.Item>
                                <Form.Item
                                    name="length"
                                    label="数据长度（字节，不包含 DI）"
                                    rules={[{ required: true }]}
                                >
                                    <InputNumber
                                        className="w-full"
                                        min={1}
                                        max={pointType === 'HEX' ? 200 : 8}
                                        precision={0}
                                    />
                                </Form.Item>
                                <Form.Item name="digits" label="小数位数">
                                    <InputNumber className="w-full" min={0} max={8} precision={0} />
                                </Form.Item>
                            </>
                        ) : (
                            <>
                                <Form.Item
                                    name="area"
                                    label="存储区域"
                                    rules={[{ required: true }]}
                                >
                                    <Select
                                        options={(protocol === 'MC'
                                            ? [
                                                  'D',
                                                  'W',
                                                  'R',
                                                  'ZR',
                                                  'M',
                                                  'X',
                                                  'Y',
                                                  'B',
                                                  'L',
                                                  'F',
                                                  'V',
                                                  'S',
                                                  'TN',
                                                  'CN',
                                                  'TS',
                                                  'CS',
                                              ]
                                            : ['D', 'CIO', 'W', 'H', 'A']
                                        ).map((value) => ({ value, label: value }))}
                                    />
                                </Form.Item>
                                <Form.Item
                                    name="address"
                                    label="地址（十进制）"
                                    tooltip={
                                        protocol === 'MC'
                                            ? 'X、Y、B、W 等十六进制地址先换算为十进制，例如 X10 填 16。'
                                            : undefined
                                    }
                                    rules={[{ required: true }]}
                                >
                                    <InputNumber
                                        className="w-full"
                                        min={0}
                                        max={protocol === 'MC' ? 16777215 : 65535}
                                        precision={0}
                                    />
                                </Form.Item>
                                {protocol === 'FINS' && pointType === 'BOOL' && (
                                    <Form.Item name="bit" label="位号">
                                        <InputNumber
                                            className="w-full"
                                            min={0}
                                            max={15}
                                            precision={0}
                                        />
                                    </Form.Item>
                                )}
                                <Form.Item name="byteOrder" label="字节序">
                                    <Select options={ByteOrderOptions} />
                                </Form.Item>
                                <Form.Item name="decimals" label="采集值小数位（-1 保留原精度）">
                                    <InputNumber
                                        className="w-full"
                                        min={-1}
                                        max={8}
                                        precision={0}
                                    />
                                </Form.Item>
                            </>
                        )}
                    </div>
                    <Divider titlePlacement="start" plain className="!my-4">
                        显示与控制
                    </Divider>
                    <PointAccessFields showWritable />
                </Form>
            </FormModal>
        </ProtocolConfigLayout>
    );
}

export const McConfigPage = () => <IndustrialConfigPage protocol="MC" />;
export const FinsConfigPage = () => <IndustrialConfigPage protocol="FINS" />;
export const Dlt645ConfigPage = () => <IndustrialConfigPage protocol="DLT645" />;

export type SaveMutation = ReturnType<typeof useProtocolConfigSave>;
