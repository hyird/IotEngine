import {
    AutoComplete,
    Button,
    Card,
    Divider,
    Empty,
    Flex,
    Form,
    Input,
    InputNumber,
    Modal,
    Popconfirm,
    Select,
    Space,
    Tag,
} from 'antd';
import type { ReactNode } from 'react';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import { checkAddressConflict } from '../protocol.schema';
import {
    buildDeviceTypeBasicConfig,
    buildRegisterGroupSections,
    getModbusDeviceTypeFormValues,
    normalizeModbusRegisters,
    normalizePacketConfig,
    numberOrDefault,
    type useProtocolConfigSave,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_DEFAULTS,
    type DeviceTypeCommonConfig,
    type Modbus,
    type ModbusDictConfig,
    type Protocol,
} from '../protocol.types';
import { PointAccessFields } from './point_access_fields';
import {
    ByteOrderOptions,
    DeviceTypeBasicSettings,
    getRegisterTypeMeta,
    numericInputClassName,
    numericUnitClassName,
    ProtocolConfigLayout,
    ProtocolPointsCards,
    REGISTER_TYPE_META,
    REGISTER_TYPE_ORDER,
    useFilterableGroupOptions,
    useProtocolConfigShell,
} from './protocol_config_layout';

const RegisterTypeOptions: {
    value: Modbus.RegisterType;
    label: string;
}[] = [
    { value: 'COIL', label: '0X - 线圈 (Coil)' },
    { value: 'DISCRETE_INPUT', label: '1X - 离散输入 (Discrete Input)' },
    { value: 'INPUT_REGISTER', label: '3X - 输入寄存器 (Input Register)' },
    { value: 'HOLDING_REGISTER', label: '4X - 保持寄存器 (Holding Register)' },
];

const DataTypeOptions: {
    value: Modbus.DataType;
    label: string;
    quantity: number;
}[] = [
    { value: 'BOOL', label: 'BOOL (1 bit)', quantity: 1 },
    { value: 'INT16', label: 'INT16 (16位有符号)', quantity: 1 },
    { value: 'UINT16', label: 'UINT16 (16位无符号)', quantity: 1 },
    { value: 'INT32', label: 'INT32 (32位有符号)', quantity: 2 },
    { value: 'UINT32', label: 'UINT32 (32位无符号)', quantity: 2 },
    { value: 'FLOAT32', label: 'FLOAT32 (32位浮点)', quantity: 2 },
    { value: 'INT64', label: 'INT64 (64位有符号)', quantity: 4 },
    { value: 'UINT64', label: 'UINT64 (64位无符号)', quantity: 4 },
    { value: 'DOUBLE', label: 'DOUBLE (64位浮点)', quantity: 4 },
];

const getQuantityByDataType = (dataType: Modbus.DataType): number => {
    const opt = DataTypeOptions.find((o) => o.value === dataType);
    return opt?.quantity ?? 1;
};

interface ModbusDeviceTypeModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    current?: Protocol.ItemFor<'Modbus'>;
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: ReturnType<typeof useProtocolConfigSave>;
}

function ModbusDeviceTypeModal({
    open,
    mode,
    current,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: ModbusDeviceTypeModalProps) {
    const [form] = Form.useForm();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(getModbusDeviceTypeFormValues(current));
    }, [current, form, open]);
    const handleOk = async () => {
        const values = await form.validateFields();
        const existingConfig = current?.config ?? { registers: [] };
        const packet = normalizePacketConfig({
            mergeGap: values.packetMergeGap,
            maxQuantity: values.packetMaxQuantity,
        });
        await saveMutation.mutateAsync({
            id: current?.id,
            protocol: 'Modbus',
            name: values.name,
            enabled: values.enabled,
            config: {
                byteOrder: values.byteOrder,
                ...buildDeviceTypeBasicConfig('Modbus', values),
                packet,
                registers: normalizeModbusRegisters(existingConfig.registers),
            },
            remark: values.remark,
        });
        onSuccess?.();
        onCancel();
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增设备类型' : '编辑设备类型'}
            open={open}
            onOk={handleOk}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical" initialValues={getModbusDeviceTypeFormValues()}>
                <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.Modbus} />
                <Divider titlePlacement="start" plain className="!my-4">
                    协议参数
                </Divider>
                <Form.Item
                    label="字节序"
                    name="byteOrder"
                    rules={[{ required: true, message: '请选择字节序' }]}
                    tooltip="不同字节序将影响寄存器值解析"
                >
                    <Select options={ByteOrderOptions} />
                </Form.Item>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item
                        label="组包地址间隙"
                        tooltip="地址间隙 <= 该值时会合并成同一读包，0 表示只合并连续地址"
                    >
                        <Space.Compact block>
                            <Form.Item name="packetMergeGap" noStyle>
                                <InputNumber min={0} max={2000} className={numericInputClassName} />
                            </Form.Item>
                            <Input
                                value="寄存器"
                                readOnly
                                tabIndex={-1}
                                className={numericUnitClassName}
                                aria-label="单位：寄存器"
                            />
                        </Space.Compact>
                    </Form.Item>
                    <Form.Item label="单包最大寄存器数" tooltip="每个读包最多读取的字寄存器数量">
                        <Space.Compact block>
                            <Form.Item name="packetMaxQuantity" noStyle>
                                <InputNumber min={1} max={125} className={numericInputClassName} />
                            </Form.Item>
                            <Input
                                value="个"
                                readOnly
                                tabIndex={-1}
                                className={numericUnitClassName}
                                aria-label="单位：个"
                            />
                        </Space.Compact>
                    </Form.Item>
                </div>
            </Form>
        </FormModal>
    );
}

interface RegisterModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    typeId?: string;
    current?: Modbus.Register;
    types: Protocol.ItemFor<'Modbus'>[];
    onCancel: () => void;
    afterClose: () => void;
    onSuccess?: () => void;
    saveMutation: ReturnType<typeof useProtocolConfigSave>;
}

function RegisterModal({
    open,
    mode,
    typeId,
    current,
    types,
    onCancel,
    afterClose,
    onSuccess,
    saveMutation,
}: RegisterModalProps) {
    const [form] = Form.useForm();
    const registerType = Form.useWatch('registerType', form);
    const dataType = Form.useWatch('dataType', form);
    const groupNames = useMemo(() => {
        const currentType = types.find((t) => t.id === typeId);
        const groups = new Set<string>();
        for (const register of currentType?.config.registers || []) {
            const group = normalizeGroupName(register.group);
            if (group) groups.add(group);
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
        if (!open || wasOpen || !typeId) return;
        form.resetFields();
        if (current) {
            form.setFieldsValue({
                ...current,
                group: normalizeGroupName(current.group) || undefined,
                boolLabel0: current.dictConfig?.items?.find((i) => i.key === '0')?.label,
                boolLabel1: current.dictConfig?.items?.find((i) => i.key === '1')?.label,
            });
        } else {
            form.setFieldsValue({
                registerType: 'HOLDING_REGISTER',
                dataType: 'INT16',
                writable: false,
            });
        }
        form.setFieldValue(
            'visible',
            !current ||
                (
                    types.find((item) => item.id === typeId)?.config as
                        | DeviceTypeCommonConfig
                        | undefined
                )?.pointVisibility?.[current.id] !== false
        );
    }, [current, form, open, typeId, types]);
    const handleOk = async () => {
        if (!typeId) return;
        const values = await form.validateFields();
        const type = types.find((t) => t.id === typeId);
        if (!type) return;
        const config = type.config;
        const registers = normalizeModbusRegisters(config.registers);
        const actualQuantity = getQuantityByDataType(values.dataType);
        if (values.address + actualQuantity - 1 > 65535) {
            Modal.error({
                title: '地址溢出',
                content: `地址 ${values.address} + 数量 ${actualQuantity} 超出范围（末地址不能超过 65535）`,
            });
            return;
        }
        const conflictCheck = checkAddressConflict(
            registers,
            {
                registerType: values.registerType,
                address: values.address,
                quantity: actualQuantity,
            },
            mode === 'edit' ? current?.id : undefined
        );
        if (conflictCheck.conflict) {
            const reg = conflictCheck.conflictWith;
            if (!reg) return;
            Modal.error({
                title: '地址冲突',
                content: `与寄存器「${reg.name}」地址范围冲突 (地址 ${reg.address}-${reg.address + reg.quantity - 1})`,
            });
            return;
        }
        let dictConfig: ModbusDictConfig | undefined;
        if (values.dataType === 'BOOL') {
            dictConfig =
                values.boolLabel0 || values.boolLabel1
                    ? {
                          items: [
                              ...(values.boolLabel0
                                  ? [{ key: '0', label: values.boolLabel0 }]
                                  : []),
                              ...(values.boolLabel1
                                  ? [{ key: '1', label: values.boolLabel1 }]
                                  : []),
                          ],
                      }
                    : undefined;
        } else {
            dictConfig = mode === 'edit' ? current?.dictConfig : undefined;
        }
        const isWritableType =
            values.registerType === 'COIL' || values.registerType === 'HOLDING_REGISTER';
        const writable = isWritableType ? !!values.writable : false;
        const group = normalizeGroupName(values.group);
        const registerFields = {
            name: values.name,
            group: group || undefined,
            registerType: values.registerType,
            address: values.address,
            dataType: values.dataType,
            byteOrder:
                values.registerType === 'HOLDING_REGISTER' ||
                values.registerType === 'INPUT_REGISTER'
                    ? values.byteOrder || undefined
                    : undefined,
            quantity: actualQuantity,
            writable,
            unit: values.unit,
            decimals: values.decimals,
            dictConfig,
            remark: values.remark,
        };
        const pointId = mode === 'create' ? createUuid() : current?.id;
        if (!pointId) return;
        const newRegisters: Modbus.Register[] =
            mode === 'create'
                ? [...registers, { id: pointId, ...registerFields }]
                : registers.map((r) => (r.id === current?.id ? { ...r, ...registerFields } : r));
        await saveMutation.mutateAsync({
            id: typeId,
            protocol: 'Modbus',
            config: {
                byteOrder: config.byteOrder,
                readInterval: config.readInterval,
                packet: normalizePacketConfig(config.packet),
                registers: newRegisters,
                pointVisibility: { ...config.pointVisibility, [pointId]: values.visible },
            },
        });
        onSuccess?.();
        onCancel();
    };
    const isBitRegister = registerType === 'COIL' || registerType === 'DISCRETE_INPUT';
    const isWordRegister = registerType === 'HOLDING_REGISTER' || registerType === 'INPUT_REGISTER';
    return (
        <FormModal
            title={mode === 'create' ? '新增寄存器' : '编辑寄存器'}
            open={open}
            onOk={handleOk}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose();
            }}
            confirmLoading={saveMutation.isPending}
            forceRender
        >
            <Form form={form} layout="vertical">
                <Form.Item
                    label="名称"
                    name="name"
                    rules={[{ required: true, message: '请输入名称' }]}
                >
                    <Input placeholder="如：温度、湿度、电压" />
                </Form.Item>

                <Form.Item label="分组" name="group" tooltip="留空归入未分组；拖动到其他分组可换组">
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
                        label="寄存器类型"
                        name="registerType"
                        rules={[{ required: true, message: '请选择寄存器类型' }]}
                    >
                        <Select
                            options={RegisterTypeOptions}
                            onChange={(val) => {
                                if (val === 'COIL' || val === 'DISCRETE_INPUT') {
                                    form.setFieldsValue({
                                        dataType: 'BOOL',
                                        decimals: undefined,
                                        writable: false,
                                        byteOrder: undefined,
                                    });
                                } else if (form.getFieldValue('dataType') === 'BOOL') {
                                    form.setFieldsValue({
                                        dataType: 'INT16',
                                        decimals: undefined,
                                        boolLabel0: undefined,
                                        boolLabel1: undefined,
                                    });
                                }
                                if (val === 'DISCRETE_INPUT' || val === 'INPUT_REGISTER') {
                                    form.setFieldsValue({ writable: false });
                                }
                            }}
                        />
                    </Form.Item>
                    <Form.Item
                        label="地址"
                        name="address"
                        rules={[{ required: true, message: '请输入地址' }]}
                    >
                        <InputNumber
                            min={0}
                            max={65535}
                            className="!w-full"
                            placeholder="0-65535"
                        />
                    </Form.Item>
                </div>

                <Form.Item
                    label="数据类型"
                    name="dataType"
                    rules={[{ required: true, message: '请选择数据类型' }]}
                >
                    <Select
                        options={
                            isBitRegister
                                ? [
                                      {
                                          value: 'BOOL' as const,
                                          label: 'BOOL (1 bit)',
                                          quantity: 1,
                                      },
                                  ]
                                : isWordRegister
                                  ? DataTypeOptions.filter((o) => o.value !== 'BOOL')
                                  : DataTypeOptions
                        }
                        disabled={isBitRegister}
                        onChange={() => {
                            form.setFieldsValue({
                                decimals: undefined,
                                boolLabel0: undefined,
                                boolLabel1: undefined,
                            });
                        }}
                    />
                </Form.Item>

                {isWordRegister && (
                    <Form.Item
                        label="字节序"
                        name="byteOrder"
                        tooltip="留空时继承设备配置；选择后仅覆盖当前寄存器的读写字节序"
                    >
                        <Select allowClear options={ByteOrderOptions} placeholder="继承设备配置" />
                    </Form.Item>
                )}

                {dataType === 'BOOL' && (
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item label="0 值显示" name="boolLabel0">
                            <Input placeholder="如：关闭、OFF" />
                        </Form.Item>
                        <Form.Item label="1 值显示" name="boolLabel1">
                            <Input placeholder="如：开启、ON" />
                        </Form.Item>
                    </div>
                )}

                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item label="单位" name="unit">
                        <Input placeholder="如：V、A、℃、%" />
                    </Form.Item>
                    {(dataType === 'FLOAT32' || dataType === 'DOUBLE') && (
                        <Form.Item label="小数位数" name="decimals">
                            <InputNumber min={0} max={8} placeholder="不限制" className="!w-full" />
                        </Form.Item>
                    )}
                </div>

                <PointAccessFields
                    showWritable={registerType === 'COIL' || registerType === 'HOLDING_REGISTER'}
                />

                <Form.Item label="备注" name="remark">
                    <Input placeholder="备注信息" />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

/**
 * Modbus 协议配置页面
 * 布局：左侧设备类型列表 + 右侧寄存器配置
 */
export const ModbusConfigPage = () => {
    const shell = useProtocolConfigShell('Modbus');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, types, refetch } = shell;
    const [typeModalOpen, setTypeModalOpen] = useState(false);
    const [typeModalState, setTypeModalState] = useState<{
        mode: 'create' | 'edit';
        current?: Protocol.ItemFor<'Modbus'>;
    }>({ mode: 'create' });
    const [registerModalOpen, setRegisterModalOpen] = useState(false);
    const [registerModalState, setRegisterModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        current?: Modbus.Register;
    }>({ mode: 'create' });
    const activeConfig = activeType?.config;
    const registers = useMemo(
        () => normalizeModbusRegisters(activeConfig?.registers),
        [activeConfig]
    );
    const registerGroups = useMemo(() => buildRegisterGroupSections(registers), [registers]);
    const writableRegisterCount = useMemo(
        () => registers.filter((register) => register.writable).length,
        [registers]
    );
    const packet = normalizePacketConfig(activeConfig?.packet);
    const handleDeleteRegister = async (registerId: string) => {
        if (!activeType || !activeConfig) return;
        await saveMutation.mutateAsync({
            id: activeType.id,
            protocol: 'Modbus',
            config: {
                ...activeConfig,
                byteOrder: activeConfig.byteOrder,
                readInterval: numberOrDefault(
                    activeConfig.readInterval,
                    DEVICE_TYPE_BASIC_DEFAULTS.readInterval
                ),
                packet: normalizePacketConfig(activeConfig.packet),
                registers: registers.filter((register) => register.id !== registerId),
            },
        });
    };
    const renderRegisterCard = (register: Modbus.Register, dragHandle: ReactNode) => {
        const meta = getRegisterTypeMeta(register.registerType);
        const typeLabel = RegisterTypeOptions.find(
            (opt) => opt.value === register.registerType
        )?.label;
        const dataTypeLabel = DataTypeOptions.find((opt) => opt.value === register.dataType)?.label;
        const byteOrderLabel = ByteOrderOptions.find(
            (opt) => opt.value === register.byteOrder
        )?.label;
        const isWritableType =
            register.registerType === 'COIL' || register.registerType === 'HOLDING_REGISTER';
        const addressLabel = `${meta.prefix}${register.address}`;
        return (
            <Card
                size="small"
                hoverable
                className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 12 } }}
            >
                <Flex justify="space-between" gap={12} align="start" className="mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-slate-800">
                            {register.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-slate-400">地址 {addressLabel}</div>
                    </div>
                    <Space size={4} className="shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                size="small"
                                type="link"
                                onClick={() => {
                                    if (!activeType) return;
                                    setRegisterModalState({
                                        mode: 'edit',
                                        typeId: activeType.id,
                                        current: register,
                                    });
                                    setRegisterModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <Popconfirm
                                title="确认删除？"
                                onConfirm={() => handleDeleteRegister(register.id)}
                            >
                                <Button size="small" danger type="link">
                                    删除
                                </Button>
                            </Popconfirm>
                        )}
                    </Space>
                </Flex>

                <Space size={6} wrap className="mb-2">
                    <Tag color={meta.color}>{typeLabel || meta.label}</Tag>
                    <Tag>{addressLabel}</Tag>
                    <Tag color="geekblue">{dataTypeLabel || register.dataType}</Tag>
                    {register.registerType === 'HOLDING_REGISTER' ||
                    register.registerType === 'INPUT_REGISTER' ? (
                        byteOrderLabel ? (
                            <Tag color="purple">字节序 {byteOrderLabel}</Tag>
                        ) : (
                            <Tag>字节序 继承设备</Tag>
                        )
                    ) : null}
                    {isWritableType && register.writable ? (
                        <Tag color="orange">读写</Tag>
                    ) : (
                        <Tag>只读</Tag>
                    )}
                    {register.unit ? <Tag>{register.unit}</Tag> : null}
                    {typeof register.decimals === 'number' ? (
                        <Tag>小数 {register.decimals}</Tag>
                    ) : null}
                </Space>

                {register.remark ? (
                    <div className="text-xs leading-5 text-slate-500">{register.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-slate-400">暂无备注</div>
                )}
            </Card>
        );
    };
    return (
        <ProtocolConfigLayout
            shell={shell}
            title="Modbus配置"
            typeSummary={(item) => `${item.config.registers?.length || 0}个寄存器`}
            onCreateType={() => {
                setTypeModalState({ mode: 'create' });
                setTypeModalOpen(true);
            }}
            onEditType={(item) => {
                setTypeModalState({ mode: 'edit', current: item });
                setTypeModalOpen(true);
            }}
            heading={
                <Space wrap>
                    <span>寄存器配置</span>
                    <Tag>
                        {ByteOrderOptions.find((o) => o.value === activeConfig?.byteOrder)?.label ||
                            'Big-endian'}
                    </Tag>
                    <Tag>
                        间隔 {activeConfig?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}
                        s
                    </Tag>
                    <Tag>组包 gap≤{packet.mergeGap}</Tag>
                    <Tag>单包≤{packet.maxQuantity}</Tag>
                    <Tag color="blue">{registers.length} 个寄存器</Tag>
                    <Tag color="geekblue">{registerGroups.length} 个分组</Tag>
                    {writableRegisterCount > 0 && (
                        <Tag color="orange">{writableRegisterCount} 个可写</Tag>
                    )}
                </Space>
            }
            actions={
                canAdd && (
                    <Button
                        type="primary"
                        onClick={() => {
                            if (!activeType) return;
                            setRegisterModalState({ mode: 'create', typeId: activeType.id });
                            setRegisterModalOpen(true);
                        }}
                    >
                        新增寄存器
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards
                    shell={shell}
                    nativeKey="registers"
                    nativePoints={registers}
                    renderNative={renderRegisterCard}
                    editDerived={editDerived}
                    minItemWidth={240}
                    empty={<Empty description="暂无寄存器，点击右上角新增寄存器" />}
                    nativeMeta={(points) =>
                        REGISTER_TYPE_ORDER.map((type) => {
                            const count = points.filter(
                                (point) => point.registerType === type
                            ).length;
                            return count > 0 ? (
                                <Tag key={type} color={REGISTER_TYPE_META[type].color}>
                                    {REGISTER_TYPE_META[type].short} {count}
                                </Tag>
                            ) : null;
                        })
                    }
                />
            )}
        >
            <ModbusDeviceTypeModal
                open={typeModalOpen}
                mode={typeModalState.mode}
                current={typeModalState.current}
                onCancel={() => setTypeModalOpen(false)}
                afterClose={() => setTypeModalState({ mode: 'create' })}
                onSuccess={refetch}
                saveMutation={saveMutation}
            />
            <RegisterModal
                open={registerModalOpen}
                mode={registerModalState.mode}
                typeId={registerModalState.typeId}
                current={registerModalState.current}
                types={types}
                onCancel={() => setRegisterModalOpen(false)}
                afterClose={() => setRegisterModalState({ mode: 'create' })}
                onSuccess={refetch}
                saveMutation={saveMutation}
            />
        </ProtocolConfigLayout>
    );
};

export default ModbusConfigPage;
