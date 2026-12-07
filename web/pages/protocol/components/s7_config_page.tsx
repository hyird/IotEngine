import {
    AutoComplete,
    Button,
    Card,
    Col,
    Divider,
    Empty,
    Flex,
    Form,
    Input,
    InputNumber,
    Popconfirm,
    Row,
    Select,
    Space,
    Tag,
} from 'antd';
import type { ReactNode } from 'react';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { normalizeGroupName } from '@/utils/group_key';
import { createUuid } from '@/utils/uuid';
import { formatTsapValue, validateTsapValue } from '../protocol.schema';
import {
    bitOnlyAreaTypes,
    buildConnectionConfig,
    buildDeviceTypeBasicConfig,
    buildGroupSections,
    buildRemoteTsapFromRackSlot,
    defaultConfig,
    getConnectionFormValues,
    getDataTypeSize,
    getPlcPreset,
    getS7DeviceTypeFormValues,
    inferConnectionMode,
    normalizeAreaTypeForPlcModel,
    normalizeS7DataType,
    plcModelOptions,
    supportsBitAddress,
    supportsS7Decimals,
    writableAreaTypes,
} from '../protocol.service';
import {
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_DEFAULTS,
    type Protocol,
    type S7,
    type S7DeviceTypeFormValues,
} from '../protocol.types';
import { PointAccessFields } from './point_access_fields';
import {
    DeviceTypeBasicSettings,
    ProtocolConfigLayout,
    ProtocolPointsCards,
    useFilterableGroupOptions,
    useProtocolConfigShell,
} from './protocol_config_layout';

const connectionTypeOptions: {
    value: S7.ConnectionType;
    label: string;
}[] = [
    { value: 'PG', label: 'PG' },
    { value: 'OP', label: 'OP' },
    { value: 'S7_BASIC', label: 'S7BASIC' },
];

const connectionModeOptions: {
    value: S7.ConnectionMode;
    label: string;
}[] = [
    { value: 'RACK_SLOT', label: 'Rack/Slot' },
    { value: 'TSAP', label: 'TSAP' },
];

const getConnectionModeOptions = (
    plcModel?: S7.PlcModel
): {
    value: S7.ConnectionMode;
    label: string;
}[] => (plcModel === 'S7-200' ? [{ value: 'TSAP', label: 'TSAP' }] : connectionModeOptions);

const connectionTypeTips: Record<S7.ConnectionType, string> = {
    PG: 'PG（编程）模式，常用于本地接线连接与离线调试',
    OP: 'OP（操作）模式，适合上位机常态采集场景',
    S7_BASIC: 'S7 Basic，兼容部分第三方网关的轻量模式',
};

const connectionModeTips: Record<S7.ConnectionMode, string> = {
    RACK_SLOT: '常规西门子 PLC 连接方式，适合 S7-300/400/1200/1500 等场景',
    TSAP: '直接指定本地/远端 TSAP，适合 S7-200、CP243 或需要手工指定 TSAP 的场景',
};

const getConnectionModeTip = (plcModel?: S7.PlcModel, connectionMode?: S7.ConnectionMode) => {
    if (plcModel === 'S7-200') {
        return 'S7-200 仅支持 TSAP 连接模式';
    }
    return connectionModeTips[connectionMode || 'RACK_SLOT'];
};

const getConnectionTypeLabel = (connectionType?: S7.ConnectionType) =>
    connectionTypeOptions.find((item) => item.value === connectionType)?.label || 'PG';

const getConnectionModeLabel = (connectionMode?: S7.ConnectionMode) =>
    connectionModeOptions.find((item) => item.value === connectionMode)?.label || 'Rack/Slot';

const getAreaTypeOptions = (
    plcModel?: S7.PlcModel
): {
    value: S7.AreaType;
    label: string;
}[] => {
    if (plcModel === 'S7-200') {
        return [
            { value: 'V', label: 'V（变量存储器）' },
            { value: 'MK', label: 'M（MK，标记位）' },
            { value: 'PE', label: 'I（PE，系统输入）' },
            { value: 'PA', label: 'Q（PA，系统输出）' },
            { value: 'CT', label: 'C（CT，计数器）' },
            { value: 'TM', label: 'T（TM，定时器）' },
        ];
    }
    return [
        { value: 'DB', label: 'DB（数据块）' },
        { value: 'MK', label: 'M（MK，标记位）' },
        { value: 'PE', label: 'I（PE，系统输入）' },
        { value: 'PA', label: 'Q（PA，系统输出）' },
        { value: 'CT', label: 'C（CT，计数器）' },
        { value: 'TM', label: 'T（TM，定时器）' },
    ];
};

const areaDataTypeOptions: {
    value: S7.AreaDataType;
    label: string;
}[] = [
    { value: 'BOOL', label: '布尔（BOOL）' },
    { value: 'INT8', label: '8位整型（INT8）' },
    { value: 'UINT8', label: '8位无符号整型（UINT8）' },
    { value: 'INT16', label: '16位有符号整型（INT16）' },
    { value: 'UINT16', label: '16位无符号整型（UINT16）' },
    { value: 'INT32', label: '32位有符号整型（INT32）' },
    { value: 'UINT32', label: '32位无符号整型（UINT32）' },
    { value: 'FLOAT', label: '浮点（FLOAT）' },
    { value: 'LREAL', label: '双精度（LREAL）' },
    { value: 'STRING', label: '字符串（STRING）' },
];

const getAreaDataTypeOptions = (
    areaType?: S7.AreaType
): {
    value: S7.AreaDataType;
    label: string;
}[] => {
    if (areaType === 'CT' || areaType === 'TM') {
        return areaDataTypeOptions.filter((item) => item.value === 'UINT16');
    }
    if (bitOnlyAreaTypes.includes(areaType || 'DB')) {
        return areaDataTypeOptions.filter((item) => item.value === 'BOOL');
    }
    return areaDataTypeOptions;
};

const areaAddressPrefixMap: Record<
    S7.AreaType,
    {
        bool: string;
        number: string;
    }
> = {
    DB: { bool: 'X', number: 'DB' },
    V: { bool: 'V', number: 'V' },
    MK: { bool: 'M', number: 'M' },
    PE: { bool: 'I', number: 'I' },
    PA: { bool: 'Q', number: 'Q' },
    CT: { bool: 'C', number: 'C' },
    TM: { bool: 'T', number: 'T' },
};

const areaAddressHintMap: Record<S7.AreaType, string> = {
    DB: 'DB1.DBX0.0、DB1.DBW10、DB1.DBD0、DB1.DBD1（LREAL，DBD 为4字节）',
    V: 'V0.0、VB10、VW20、VD30',
    MK: 'M0.0、MB10、MW20、MD30',
    PE: 'I0.0、IB10、IW20、ID30',
    PA: 'Q0.0、QB10、QW20、QD30',
    CT: 'C0、C1',
    TM: 'T0、T1',
};

const areaAddressTypeMap: Record<S7.AreaDataType, string> = {
    BOOL: 'X',
    INT8: 'B',
    UINT8: 'B',
    INT16: 'W',
    UINT16: 'W',
    INT32: 'D',
    UINT32: 'D',
    FLOAT: 'D',
    LREAL: 'D',
    STRING: 'B',
};

const getAreaAddressSample = (
    areaType?: S7.AreaType,
    dataType?: S7.AreaDataType,
    dbNumber?: number,
    start?: number,
    bit?: number
) => {
    if (!areaType) return '';
    const safeStart = typeof start === 'number' ? start : 0;
    const safeBit = typeof bit === 'number' ? bit : 0;
    const area = areaAddressPrefixMap[areaType];
    const suffix = areaAddressTypeMap[dataType || 'INT16'];
    if (areaType === 'CT' || areaType === 'TM') {
        return `${area.number}${safeStart}`;
    }
    if (areaType === 'DB') {
        if (!dbNumber) return '';
        if (suffix === 'X') return `DB${dbNumber}.DBX${safeStart}.${safeBit}`;
        return `DB${dbNumber}.DB${suffix}${safeStart}`;
    }
    if (areaType === 'V') {
        if (suffix === 'X') return `V${safeStart}.${safeBit}`;
        return `V${suffix}${safeStart}`;
    }
    if (suffix === 'X') return `${area.bool}${safeStart}.${safeBit}`;
    return `${area.number}${suffix}${safeStart}`;
};

const getAddressSuffixExample = (areaType?: S7.AreaType, dataType?: S7.AreaDataType) => {
    if (!areaType) return '';
    const area = areaAddressPrefixMap[areaType];
    if (areaType === 'CT' || areaType === 'TM') return '';
    const suffix = areaAddressTypeMap[dataType || 'INT16'];
    if (areaType === 'V') {
        if (suffix === 'X') return 'V0.0';
        return `V${suffix}0`;
    }
    if (suffix === 'X') return `${area.bool}X.0`;
    return `${area.number}${suffix}0`;
};

const getAddressRuleText = (areaType: S7.AreaType | undefined, isBool: boolean) => {
    if (areaType === 'DB') {
        return isBool ? '请输入 DB 位号（如 DB1.DBX0.0）' : '请输入 DB 字节偏移（如 DB1.DBW10）';
    }
    if (areaType === 'V') {
        return isBool ? '请输入 V 位地址（如 V0.0）' : '请输入 V 偏移（如 VB10 / VW20）';
    }
    if (areaType === 'CT') {
        return '请输入计数器地址（如 C0）';
    }
    if (areaType === 'TM') {
        return '请输入定时器地址（如 T0）';
    }
    return isBool ? '请输入位地址（如 M0.0/I0.1/Q1.2）' : '请输入字节偏移';
};

const getAreaAddressRangeText = (area: S7.Area) => {
    const dataType = normalizeS7DataType(area.dataType);
    const start = typeof area.start === 'number' && area.start >= 0 ? area.start : 0;
    const size =
        typeof area.size === 'number' && area.size > 0 ? area.size : getDataTypeSize(dataType) || 1;
    const end =
        dataType === 'STRING'
            ? start + Math.max(size, 1) - 1
            : dataType === 'LREAL'
              ? start + 1
              : start;
    const startBit = typeof area.startBit === 'number' ? area.startBit : 0;
    const startAddress = getAreaAddressSample(area.area, dataType, area.dbNumber, start, startBit);
    const endAddress = getAreaAddressSample(area.area, dataType, area.dbNumber, end, startBit);
    return {
        start: startAddress || '地址异常',
        end: endAddress || '地址异常',
    };
};

export interface AreaModalProps {
    open: boolean;
    mode: 'create' | 'edit';
    initialValue?: S7.Area;
    plcModel?: S7.PlcModel;
    groupOptions?: string[];
    saving?: boolean;
    onCancel: () => void;
    afterClose?: () => void;
    visible?: boolean;
    onSubmit: (value: S7.Area, visible: boolean) => Promise<void> | void;
}

const EMPTY_GROUP_OPTIONS: string[] = [];

export function AreaModal({
    open,
    mode,
    initialValue,
    visible = true,
    plcModel,
    groupOptions = EMPTY_GROUP_OPTIONS,
    saving = false,
    onCancel,
    afterClose,
    onSubmit,
}: AreaModalProps) {
    const [form] = Form.useForm<S7.Area & { visible: boolean }>();
    const prevOpenRef = useRef(false);
    const areaType = Form.useWatch('area', form);
    const dataType = normalizeS7DataType(Form.useWatch('dataType', form) as string | undefined);
    const dbNumber = Form.useWatch('dbNumber', form);
    const startAddress = Form.useWatch('start', form);
    const startBit = Form.useWatch('startBit', form);
    const stringLength = Form.useWatch('size', form);
    const parsedAreaType = areaType as S7.AreaType | undefined;
    const areaTypeOptions = getAreaTypeOptions(plcModel);
    const defaultAreaType = areaTypeOptions[0]?.value ?? 'DB';
    const normalizedInitialArea =
        normalizeAreaTypeForPlcModel(plcModel, initialValue?.area) ?? defaultAreaType;
    const initialDataType = normalizeS7DataType(initialValue?.dataType as string | undefined);
    const initialDbNumber =
        normalizedInitialArea === 'V'
            ? undefined
            : (initialValue?.dbNumber ?? (normalizedInitialArea === 'DB' ? 1 : undefined));
    const initialFormValues = useMemo<Partial<S7.Area>>(
        () =>
            initialValue
                ? {
                      ...initialValue,
                      area: normalizedInitialArea,
                      dbNumber: initialDbNumber,
                      dataType: initialDataType,
                      decimals: supportsS7Decimals(initialDataType)
                          ? initialValue.decimals
                          : undefined,
                      group: initialValue.group,
                  }
                : {
                      name: '',
                      group: undefined,
                      area: defaultAreaType,
                      dbNumber: initialDbNumber,
                      dataType: 'INT16' as S7.AreaDataType,
                      start: 0,
                      size: 1,
                      unit: undefined,
                      decimals: undefined,
                      writable: false,
                      remark: '',
                      startBit: undefined,
                  },
        [defaultAreaType, initialDataType, initialDbNumber, initialValue, normalizedInitialArea]
    );
    const groupOptionList = useFilterableGroupOptions(groupOptions);
    const isStringType = dataType === 'STRING';
    const isBoolDataType = dataType === 'BOOL';
    const canUseDecimals = supportsS7Decimals(dataType);
    const isWritableArea = writableAreaTypes.includes(parsedAreaType as S7.AreaType);
    const showBitInput = supportsBitAddress(parsedAreaType, dataType);
    const addressExample = getAddressSuffixExample(parsedAreaType, dataType);
    const calcPreviewSize =
        dataType === 'STRING'
            ? typeof stringLength === 'number' && stringLength > 0
                ? stringLength
                : 1
            : getDataTypeSize(dataType);
    const startOffset = typeof startAddress === 'number' && startAddress >= 0 ? startAddress : 0;
    const endOffset =
        dataType === 'STRING'
            ? startOffset + Math.max(calcPreviewSize, 1) - 1
            : dataType === 'LREAL'
              ? startOffset + 1
              : startOffset;
    const addressSample = getAreaAddressSample(
        parsedAreaType,
        dataType,
        dbNumber,
        startOffset,
        startBit
    );
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue({ ...initialFormValues, visible });
    }, [form, initialFormValues, open, visible]);
    const endAddressSample = getAreaAddressSample(
        parsedAreaType,
        dataType,
        dbNumber,
        endOffset,
        startBit
    );
    const canUseBoolAddress =
        parsedAreaType === 'DB' ||
        parsedAreaType === 'V' ||
        parsedAreaType === 'MK' ||
        parsedAreaType === 'PE' ||
        parsedAreaType === 'PA';
    const handleOk = async () => {
        const { visible: pointVisible, ...values } = await form.validateFields();
        const resolvedDataType =
            parsedAreaType === 'CT' || parsedAreaType === 'TM'
                ? values.dataType || 'UINT16'
                : parsedAreaType === 'PE' || parsedAreaType === 'PA'
                  ? 'BOOL'
                  : values.dataType;
        const size =
            resolvedDataType === 'STRING' ? values.size : getDataTypeSize(resolvedDataType);
        const nextDbNumber = parsedAreaType === 'DB' ? values.dbNumber : undefined;
        const nextStartBit = isBoolDataType && canUseBoolAddress ? values.startBit : undefined;
        const nextDecimals =
            supportsS7Decimals(resolvedDataType) && typeof values.decimals === 'number'
                ? values.decimals
                : undefined;
        const nextValues = {
            ...values,
            group: normalizeGroupName(values.group) || undefined,
            dbNumber: nextDbNumber,
            startBit: nextStartBit,
            decimals: nextDecimals,
            dataType: resolvedDataType,
            id: mode === 'create' ? createUuid() : initialValue?.id || values.id,
            size,
            writable: isWritableArea ? values.writable : false,
        };
        await onSubmit(nextValues, pointVisible);
    };
    return (
        <FormModal
            title={mode === 'create' ? '新增数据区' : '编辑数据区'}
            open={open}
            confirmLoading={saving}
            onCancel={onCancel}
            afterClose={() => {
                form.resetFields();
                afterClose?.();
            }}
            onOk={handleOk}
            destroyOnHidden
        >
            <Form form={form} layout="vertical" initialValues={initialFormValues}>
                <Form.Item
                    name="name"
                    label="数据区名称"
                    rules={[{ required: true, message: '请输入数据区名称' }]}
                >
                    <Input placeholder="例如: 温度" />
                </Form.Item>
                <Form.Item name="group" label="分组" tooltip="留空归入未分组；拖动到其他分组可换组">
                    <AutoComplete
                        allowClear
                        options={groupOptionList.options}
                        placeholder="例如: 基础信息、告警、控制"
                        filterOption={false}
                        onOpenChange={groupOptionList.onOpenChange}
                        onSearch={groupOptionList.onSearch}
                    />
                </Form.Item>
                <Row gutter={12}>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            name="area"
                            label="数据区类型"
                            rules={[{ required: true }]}
                            tooltip={
                                plcModel === 'S7-200'
                                    ? 'S7-200 使用 V/M/I/Q/C/T 区域'
                                    : '不同区域类型映射不同读取方式'
                            }
                        >
                            <Select
                                options={areaTypeOptions}
                                onChange={(value: S7.AreaType) => {
                                    const currentDataType = normalizeS7DataType(
                                        form.getFieldValue('dataType') as string | undefined
                                    );
                                    const updates: Partial<S7.Area> = {};
                                    const nextDataType =
                                        value === 'CT' || value === 'TM'
                                            ? 'UINT16'
                                            : bitOnlyAreaTypes.includes(value)
                                              ? 'BOOL'
                                              : currentDataType;
                                    if (value === 'CT' || value === 'TM') {
                                        updates.dataType = nextDataType;
                                        updates.size = getDataTypeSize(nextDataType);
                                    } else if (bitOnlyAreaTypes.includes(value)) {
                                        updates.dataType = nextDataType;
                                        updates.size = getDataTypeSize('BOOL');
                                    } else if (nextDataType !== 'STRING') {
                                        updates.size = getDataTypeSize(nextDataType);
                                    }
                                    if (value !== 'DB') {
                                        updates.dbNumber = undefined;
                                    }
                                    if (value === 'DB' && form.getFieldValue('dbNumber') == null) {
                                        updates.dbNumber = 1;
                                    }
                                    updates.startBit = undefined;
                                    if (!supportsS7Decimals(nextDataType)) {
                                        updates.decimals = undefined;
                                    }
                                    if (Object.keys(updates).length > 0) {
                                        form.setFieldsValue(updates);
                                    }
                                }}
                            />
                        </Form.Item>
                    </Col>
                    <Col xs={24} sm={12}>
                        <Form.Item
                            name="dataType"
                            label="数据类型"
                            rules={[{ required: true }]}
                            tooltip="不同数据类型对应不同解析方式"
                        >
                            <Select
                                options={getAreaDataTypeOptions(
                                    areaType as S7.AreaType | undefined
                                )}
                                onChange={(value: S7.AreaDataType) => {
                                    const updates: Partial<S7.Area> = {};
                                    if (value !== 'BOOL') {
                                        updates.startBit = undefined;
                                    }
                                    if (value === 'STRING') {
                                        const currentSize = form.getFieldValue('size') as
                                            | number
                                            | undefined;
                                        if (
                                            typeof currentSize !== 'number' ||
                                            Number.isNaN(currentSize)
                                        ) {
                                            updates.size = 1;
                                        }
                                    } else {
                                        updates.size = getDataTypeSize(value);
                                    }
                                    if (!supportsS7Decimals(value)) {
                                        updates.decimals = undefined;
                                    }
                                    if (Object.keys(updates).length > 0) {
                                        form.setFieldsValue(updates);
                                    }
                                }}
                            />
                        </Form.Item>
                    </Col>
                </Row>
                {areaType === 'DB' && (
                    <Row gutter={12}>
                        <Col xs={24} sm={12}>
                            <Form.Item
                                name="dbNumber"
                                label="DB 编号"
                                rules={[{ required: true, message: '请输入 DB 编号' }]}
                                tooltip="示例：S7-300 上可读 DB1~DB999；S7-1200 常见为 DB1、DB100 等"
                            >
                                <InputNumber min={1} className="w-full" />
                            </Form.Item>
                        </Col>
                    </Row>
                )}
                <Flex gap={16} className="w-full" align="flex-start" wrap>
                    <Form.Item
                        name="start"
                        label="起始偏移"
                        rules={[
                            {
                                required: true,
                                message: getAddressRuleText(parsedAreaType, isBoolDataType),
                            },
                            { type: 'number', min: 0, message: '偏移不能小于 0' },
                        ]}
                        className="flex-1"
                    >
                        <InputNumber min={0} className="!w-full" />
                    </Form.Item>
                    {showBitInput && (
                        <Form.Item
                            name="startBit"
                            label="位号"
                            rules={
                                isBoolDataType
                                    ? [
                                          { required: true, message: '请输入位号' },
                                          {
                                              type: 'number',
                                              min: 0,
                                              max: 7,
                                              message: '位号只能是 0~7',
                                          },
                                      ]
                                    : undefined
                            }
                            className="flex-1"
                        >
                            <InputNumber min={0} max={7} className="!w-full" />
                        </Form.Item>
                    )}
                    {isStringType && (
                        <Form.Item
                            name="size"
                            label="长度（字节）"
                            rules={[{ required: true, message: '请输入字符串长度' }]}
                            className="flex-1"
                            tooltip="字符串长度单位为字节"
                        >
                            <InputNumber min={1} className="!w-full" />
                        </Form.Item>
                    )}
                </Flex>
                <Form.Item label="地址示例">
                    <div className="text-xs text-slate-500">
                        参考示例：
                        {addressExample ||
                            (parsedAreaType ? '按区域规则自动拼接' : '请先选择数据区类型')}
                    </div>
                    <div className="text-xs text-slate-500">
                        {areaType ? `示例：${areaAddressHintMap[areaType]}` : '请先选择数据区类型'}
                    </div>
                    <div className="text-xs text-slate-500">
                        当前起始地址：{addressSample || '暂无'}
                    </div>
                    <div className="text-xs text-slate-500">
                        当前结束地址：{endAddressSample || '暂无'}
                    </div>
                </Form.Item>
                <Row gutter={12}>
                    <Col xs={24} sm={canUseDecimals ? 12 : 24}>
                        <Form.Item name="unit" label="单位">
                            <Input placeholder="如：V、A、℃、%" />
                        </Form.Item>
                    </Col>
                    {canUseDecimals && (
                        <Col xs={24} sm={12}>
                            <Form.Item name="decimals" label="小数位数">
                                <InputNumber
                                    min={0}
                                    max={8}
                                    placeholder="例如 2"
                                    className="!w-full"
                                />
                            </Form.Item>
                        </Col>
                    )}
                </Row>
                <PointAccessFields showWritable={isWritableArea} />
                <Form.Item name="remark" label="备注">
                    <Input.TextArea rows={3} placeholder="备注说明" />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

const EMPTY_S7_AREAS: S7.Area[] = [];

/**
 * S7 协议配置页面
 * 布局：左侧设备类型列表 + 右侧数据区配置
 */
export const S7ConfigPage = () => {
    const shell = useProtocolConfigShell('S7');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, refetch } = shell;
    const activeTypeId = activeType?.id;
    const [deviceTypeModalOpen, setDeviceTypeModalOpen] = useState(false);
    const [editingDeviceType, setEditingDeviceType] = useState(false);
    const [editingDeviceTypeItem, setEditingDeviceTypeItem] = useState<Protocol.ItemFor<'S7'>>();
    const [createForm] = Form.useForm<S7DeviceTypeFormValues>();
    const [areaModalOpen, setAreaModalOpen] = useState(false);
    const [editingAreaId, setEditingAreaId] = useState<string | null>(null);
    const selectedPlcModel = Form.useWatch('plcModel', createForm) as S7.PlcModel | undefined;
    const selectedConnectionType = Form.useWatch('connectionType', createForm) as
        | S7.ConnectionType
        | undefined;
    const selectedConnectionMode = Form.useWatch('connectionMode', createForm) as
        | S7.ConnectionMode
        | undefined;
    const connectionTypeTip = connectionTypeTips[selectedConnectionType || 'PG'];
    const connectionModeTip = getConnectionModeTip(selectedPlcModel, selectedConnectionMode);
    const connectionModeSelectOptions = getConnectionModeOptions(selectedPlcModel);
    const prevTypeModalOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevTypeModalOpenRef.current;
        prevTypeModalOpenRef.current = deviceTypeModalOpen;
        if (!deviceTypeModalOpen || wasOpen) return;
        createForm.resetFields();
        createForm.setFieldsValue(getS7DeviceTypeFormValues(editingDeviceTypeItem));
    }, [createForm, deviceTypeModalOpen, editingDeviceTypeItem]);
    const activeConfig = activeType?.config ?? null;
    const activeAreas = activeConfig?.areas ?? EMPTY_S7_AREAS;
    const areaGroups = useMemo(() => buildGroupSections(activeAreas), [activeAreas]);
    const areaGroupNames = useMemo(
        () =>
            Array.from(
                new Set(activeAreas.map((area) => normalizeGroupName(area.group)).filter(Boolean))
            ),
        [activeAreas]
    );
    const activeConnectionMode = activeConfig
        ? inferConnectionMode(activeConfig.plcModel, activeConfig.connection)
        : undefined;
    const activeConnectionPreset = activeConfig
        ? getConnectionFormValues(activeConfig.plcModel, activeConfig.connection)
        : null;
    const renderAreaCard = (area: S7.Area, dragHandle: ReactNode) => {
        const displayArea =
            normalizeAreaTypeForPlcModel(activeConfig?.plcModel, area.area) ?? area.area;
        const displayDataType = normalizeS7DataType(area.dataType);
        const addressRange = getAreaAddressRangeText({ ...area, area: displayArea });
        const canShowDecimals = supportsS7Decimals(displayDataType);
        const areaLocationLabel =
            displayArea === 'DB'
                ? `DB ${area.dbNumber ?? '-'}`
                : displayArea === 'V'
                  ? 'V 区'
                  : `${displayArea} 区`;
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
                            {area.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-slate-400">
                            起始 {addressRange.start} · 结束 {addressRange.end}
                        </div>
                    </div>
                    <Space size={4} className="shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                size="small"
                                type="link"
                                onClick={() => {
                                    setEditingAreaId(area.id);
                                    setAreaModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <Popconfirm
                                title="确认删除该数据区？"
                                onConfirm={async () => {
                                    if (!activeTypeId || !activeConfig) return;
                                    await saveMutation.mutateAsync({
                                        id: activeTypeId,
                                        protocol: 'S7',
                                        config: {
                                            ...activeConfig,
                                            areas: activeAreas.filter(
                                                (item) => item.id !== area.id
                                            ),
                                        },
                                    });
                                    await refetch();
                                }}
                            >
                                <Button size="small" danger type="link">
                                    删除
                                </Button>
                            </Popconfirm>
                        )}
                    </Space>
                </Flex>

                <Space size={6} wrap className="mb-2">
                    <Tag color="blue">{displayArea}</Tag>
                    <Tag color="geekblue">{displayDataType}</Tag>
                    <Tag>{areaLocationLabel}</Tag>
                    <Tag>{area.size} 字节</Tag>
                    {area.writable ? <Tag color="orange">可写</Tag> : <Tag>只读</Tag>}
                    {area.unit ? <Tag>{area.unit}</Tag> : null}
                    {canShowDecimals && typeof area.decimals === 'number' ? (
                        <Tag>小数位数 {area.decimals}</Tag>
                    ) : null}
                    {displayDataType === 'BOOL' && typeof area.startBit === 'number' ? (
                        <Tag>位 {area.startBit}</Tag>
                    ) : null}
                </Space>

                {area.remark ? (
                    <div className="text-xs leading-5 text-slate-500">{area.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-slate-400">暂无备注</div>
                )}
            </Card>
        );
    };
    const openDeviceTypeModal = (item?: Protocol.ItemFor<'S7'>) => {
        setEditingDeviceType(Boolean(item));
        setEditingDeviceTypeItem(item);
        setDeviceTypeModalOpen(true);
    };
    const handlePlcModelChange = (plcModel: S7.PlcModel) => {
        const preset = getPlcPreset(plcModel);
        createForm.setFieldsValue({
            connectionMode: preset.mode,
            rack: preset.rack,
            slot: preset.slot,
            localTSAP: preset.localTSAP,
            remoteTSAP: preset.remoteTSAP,
        });
    };
    const handleConnectionModeChange = (connectionMode: S7.ConnectionMode) => {
        const plcModel =
            (createForm.getFieldValue('plcModel') as S7.PlcModel | undefined) ?? 'S7-1200';
        const preset = getPlcPreset(plcModel);
        if (connectionMode === 'RACK_SLOT') {
            createForm.setFieldsValue({
                rack: (createForm.getFieldValue('rack') as number | undefined) ?? preset.rack,
                slot: (createForm.getFieldValue('slot') as number | undefined) ?? preset.slot,
            });
            return;
        }
        const connectionType =
            (createForm.getFieldValue('connectionType') as S7.ConnectionType | undefined) ?? 'PG';
        const rack = (createForm.getFieldValue('rack') as number | undefined) ?? preset.rack;
        const slot = (createForm.getFieldValue('slot') as number | undefined) ?? preset.slot;
        const currentLocalTSAP = formatTsapValue(
            createForm.getFieldValue('localTSAP') as string | undefined
        );
        const currentRemoteTSAP = formatTsapValue(
            createForm.getFieldValue('remoteTSAP') as string | undefined
        );
        createForm.setFieldsValue({
            localTSAP: currentLocalTSAP ?? (preset.mode === 'TSAP' ? preset.localTSAP : '0100'),
            remoteTSAP:
                currentRemoteTSAP ??
                (preset.mode === 'TSAP'
                    ? preset.remoteTSAP
                    : buildRemoteTsapFromRackSlot(rack, slot, connectionType)),
        });
    };
    const handleSaveDeviceType = async () => {
        const values = await createForm.validateFields();
        if (editingDeviceType) {
            if (!editingDeviceTypeItem) return;
            const currentConfig = editingDeviceTypeItem.config ?? defaultConfig();
            const nextConfig: S7.Config = {
                ...currentConfig,
                plcModel: values.plcModel,
                connection: {
                    ...currentConfig.connection,
                    ...buildConnectionConfig(values),
                },
                ...buildDeviceTypeBasicConfig('S7', values),
            };
            await saveMutation.mutateAsync({
                id: editingDeviceTypeItem.id,
                protocol: 'S7',
                name: values.name,
                enabled: values.enabled,
                config: nextConfig,
                remark: values.remark,
            });
        } else {
            const nextConfig: S7.Config = {
                ...defaultConfig(),
                deviceType: values.name,
                plcModel: values.plcModel,
                ...buildDeviceTypeBasicConfig('S7', values),
                connection: buildConnectionConfig(values),
            };
            await saveMutation.mutateAsync({
                protocol: 'S7',
                name: values.name,
                enabled: values.enabled,
                config: nextConfig,
                remark: values.remark,
            });
        }
        setDeviceTypeModalOpen(false);
        await refetch();
    };
    const editingArea = activeConfig?.areas.find((area) => area.id === editingAreaId);
    const editingAreaInitialValue = useMemo(
        () =>
            editingArea
                ? {
                      ...editingArea,
                      area:
                          normalizeAreaTypeForPlcModel(activeConfig?.plcModel, editingArea.area) ??
                          editingArea.area,
                      dataType: bitOnlyAreaTypes.includes(editingArea.area as S7.AreaType)
                          ? ('BOOL' as const)
                          : editingArea.area === 'CT' || editingArea.area === 'TM'
                            ? ('UINT16' as const)
                            : normalizeS7DataType(editingArea.dataType),
                      size: bitOnlyAreaTypes.includes(editingArea.area as S7.AreaType)
                          ? 1
                          : editingArea.area === 'CT' || editingArea.area === 'TM'
                            ? getDataTypeSize('UINT16')
                            : editingArea.size,
                      dbNumber:
                          normalizeAreaTypeForPlcModel(activeConfig?.plcModel, editingArea.area) ===
                          'V'
                              ? undefined
                              : editingArea.dbNumber,
                      startBit: editingArea.startBit,
                  }
                : undefined,
        [activeConfig?.plcModel, editingArea]
    );
    return (
        <ProtocolConfigLayout
            shell={shell}
            title="S7配置"
            typeSummary={(item) => `${item.config.areas?.length || 0}个数据区`}
            onCreateType={() => openDeviceTypeModal()}
            onEditType={openDeviceTypeModal}
            heading={
                <Space wrap>
                    <span>数据区配置</span>
                    {activeType?.enabled ? (
                        <Tag color="green">启用</Tag>
                    ) : (
                        <Tag color="red">禁用</Tag>
                    )}
                    <Tag color={activeConnectionMode === 'TSAP' ? 'cyan' : 'blue'}>
                        {getConnectionModeLabel(activeConnectionMode)}
                    </Tag>
                    <Tag color="geekblue">{activeAreas.length} 个数据区</Tag>
                    <Tag color="purple">{areaGroups.length} 个分组</Tag>
                    {activeConnectionMode === 'TSAP' ? (
                        <Tag>
                            TSAP {activeConnectionPreset?.localTSAP ?? '0100'} /{' '}
                            {activeConnectionPreset?.remoteTSAP ?? '0100'}
                        </Tag>
                    ) : (
                        <>
                            <Tag color="blue">
                                {getConnectionTypeLabel(activeConfig?.connection?.connectionType)}
                            </Tag>
                            <Tag>
                                Rack {activeConnectionPreset?.rack ?? 0} / Slot{' '}
                                {activeConnectionPreset?.slot ?? 1}
                            </Tag>
                        </>
                    )}
                    <Tag>
                        读取间隔{' '}
                        {activeConfig?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}s
                    </Tag>
                </Space>
            }
            actions={
                canAdd && (
                    <Button
                        type="primary"
                        onClick={() => {
                            setEditingAreaId(null);
                            setAreaModalOpen(true);
                        }}
                    >
                        新增数据区
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards
                    shell={shell}
                    nativeKey="areas"
                    nativePoints={activeAreas}
                    renderNative={renderAreaCard}
                    editDerived={editDerived}
                    minItemWidth={320}
                    empty={<Empty description="暂无数据区，点击右上角新增数据区" />}
                />
            )}
        >
            <FormModal
                title={editingDeviceType ? '编辑设备类型' : '新建设备类型'}
                open={deviceTypeModalOpen}
                confirmLoading={saveMutation.isPending}
                onCancel={() => setDeviceTypeModalOpen(false)}
                afterClose={() => {
                    setEditingDeviceType(false);
                    setEditingDeviceTypeItem(undefined);
                    createForm.resetFields();
                }}
                onOk={handleSaveDeviceType}
                forceRender
            >
                <Form
                    form={createForm}
                    layout="vertical"
                    initialValues={getS7DeviceTypeFormValues()}
                >
                    <DeviceTypeBasicSettings {...DEVICE_TYPE_BASIC_CAPABILITIES.S7} />
                    <Divider titlePlacement="start" plain className="!my-4">
                        连接参数
                    </Divider>
                    <Form.Item
                        name="plcModel"
                        label="PLC型号"
                        rules={[{ required: true, message: '请选择PLC型号' }]}
                        tooltip="切换型号会自动带入对应的默认连接模式和参数"
                    >
                        <Select
                            options={plcModelOptions.map(({ value, label }) => ({ value, label }))}
                            onChange={(value) => handlePlcModelChange(value as S7.PlcModel)}
                        />
                    </Form.Item>
                    <Form.Item
                        name="connectionMode"
                        label="连接模式"
                        rules={[{ required: true, message: '请选择连接模式' }]}
                        tooltip={connectionModeTip}
                    >
                        <Select
                            options={connectionModeSelectOptions}
                            onChange={(value) =>
                                handleConnectionModeChange(value as S7.ConnectionMode)
                            }
                        />
                    </Form.Item>
                    {selectedConnectionMode === 'TSAP' ? (
                        <Row gutter={12}>
                            <Col xs={24} sm={12}>
                                <Form.Item
                                    name="localTSAP"
                                    label="本地 TSAP"
                                    rules={[
                                        { required: true, message: '请输入本地 TSAP' },
                                        { validator: validateTsapValue },
                                    ]}
                                    tooltip="支持 4D57、0200、0x4D57、4D.57"
                                >
                                    <Input placeholder="例如 4D57" />
                                </Form.Item>
                            </Col>
                            <Col xs={24} sm={12}>
                                <Form.Item
                                    name="remoteTSAP"
                                    label="远端 TSAP"
                                    rules={[
                                        { required: true, message: '请输入远端 TSAP' },
                                        { validator: validateTsapValue },
                                    ]}
                                    tooltip="S7-200 常见值为 4D57 或 0200"
                                >
                                    <Input placeholder="例如 4D57" />
                                </Form.Item>
                            </Col>
                        </Row>
                    ) : (
                        <>
                            <Form.Item
                                name="connectionType"
                                label="连接类型"
                                rules={[{ required: true, message: '请选择连接类型' }]}
                                tooltip={connectionTypeTip}
                            >
                                <Select options={connectionTypeOptions} />
                            </Form.Item>
                            <Row gutter={12}>
                                <Col xs={24} sm={12}>
                                    <Form.Item
                                        name="rack"
                                        label="Rack"
                                        rules={[{ required: true, message: '请输入 Rack' }]}
                                        tooltip="西门子机架号，通常从 0 开始"
                                    >
                                        <InputNumber min={0} className="w-full" />
                                    </Form.Item>
                                </Col>
                                <Col xs={24} sm={12}>
                                    <Form.Item
                                        name="slot"
                                        label="Slot"
                                        rules={[{ required: true, message: '请输入 Slot' }]}
                                        tooltip="CPU 或通信模块所在槽位"
                                    >
                                        <InputNumber min={0} className="w-full" />
                                    </Form.Item>
                                </Col>
                            </Row>
                        </>
                    )}
                    <Form.Item
                        name="probeMode"
                        label="连接探测模式"
                        rules={[{ required: true, message: '请选择探测模式' }]}
                        tooltip="标准模式完成 ISO-CC 和通信协商后才读数据；兼容模式直接读；自动模式仅在标准握手超时后降级"
                    >
                        <Select
                            options={[
                                { value: 'STANDARD', label: '标准模式（推荐）' },
                                { value: 'COMPATIBLE', label: '兼容模式（直接读）' },
                                { value: 'AUTO', label: '自动降级' },
                            ]}
                        />
                    </Form.Item>
                    <Row gutter={12}>
                        <Col xs={24} sm={12}>
                            <Form.Item
                                name="handshakeTimeout"
                                label="握手超时"
                                rules={[{ required: true, message: '请输入握手超时' }]}
                            >
                                <InputNumber
                                    min={1000}
                                    max={30000}
                                    step={1000}
                                    className="w-full"
                                    suffix="ms"
                                />
                            </Form.Item>
                        </Col>
                        <Col xs={24} sm={12}>
                            <Form.Item
                                name="directProbeTimeout"
                                label="兼容探测超时"
                                rules={[{ required: true, message: '请输入兼容探测超时' }]}
                            >
                                <InputNumber
                                    min={1000}
                                    max={30000}
                                    step={1000}
                                    className="w-full"
                                    suffix="ms"
                                />
                            </Form.Item>
                        </Col>
                    </Row>
                </Form>
            </FormModal>

            <AreaModal
                open={areaModalOpen}
                mode={editingArea ? 'edit' : 'create'}
                initialValue={editingAreaInitialValue}
                plcModel={activeConfig?.plcModel}
                groupOptions={areaGroupNames}
                saving={saveMutation.isPending}
                onCancel={() => setAreaModalOpen(false)}
                afterClose={() => setEditingAreaId(null)}
                visible={!editingArea || activeConfig?.pointVisibility?.[editingArea.id] !== false}
                onSubmit={async (value, visible) => {
                    if (!activeTypeId || !activeConfig) return;
                    const nextAreas = activeConfig.areas.some((area) => area.id === value.id)
                        ? activeConfig.areas.map((area) => (area.id === value.id ? value : area))
                        : [...activeConfig.areas, value];
                    await saveMutation.mutateAsync({
                        id: activeTypeId,
                        protocol: 'S7',
                        config: {
                            ...activeConfig,
                            areas: nextAreas,
                            pointVisibility: {
                                ...activeConfig.pointVisibility,
                                [value.id]: visible,
                            },
                        },
                    });
                    await refetch();
                    setAreaModalOpen(false);
                }}
            />
        </ProtocolConfigLayout>
    );
};

export default S7ConfigPage;
