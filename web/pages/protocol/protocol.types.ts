import type { PageParams } from '@/types/pagination';
import type { DerivedOutputConfig } from '@/utils/derived_point';
/**
 * 协议配置类型定义
 */
/** 协议类型 */
export const PROTOCOL_TYPES = ['SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT'] as const;
export const CONFIG_PROTOCOL_TYPES = [...PROTOCOL_TYPES, 'ExternalIO'] as const;
export type AcquisitionProtocolType = (typeof PROTOCOL_TYPES)[number];
export type ProtocolType = (typeof CONFIG_PROTOCOL_TYPES)[number];

export interface ExternalIoPoint {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    kind: 'DI' | 'DO' | 'AI';
    channel: string;
    unit?: string;
    visible?: boolean;
}

export interface ExternalIoConfig extends DeviceTypeCommonConfig {
    edgeNodeModel?: string;
    points: ExternalIoPoint[];
}

export interface ExternalIoHardwareModel {
    model: string;
    channels: { channel: string; kind: ExternalIoPoint['kind']; controllable: boolean }[];
}

export interface DeviceParameterDefinition {
    name: string;
    dataType: 'STRING' | 'DOUBLE' | 'BOOL' | 'JSON';
}
export interface MqttPoint {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    field: string;
    dataType: 'BOOL' | 'STRING' | 'DOUBLE';
    unit?: string;
    writable?: boolean;
    enumValues?: { input: string; output: string }[];
}
export type MqttTimeSource = 'payload' | 'received';
export interface MqttConfig extends DeviceTypeCommonConfig {
    identityProperty: string;
    reports?: MqttReportMessage[];
    storagePolicy: StoragePolicy;
    topic: string;
    recordsPath?: string;
    deviceCodeField?: string;
    identitySource?: 'bound' | 'payload' | 'topic';
    topicDeviceSegment?: number;
    payloadFormat?: 'json' | 'text' | 'binary';
    delimiter?: string;
    recordDelimiter?: string;
    recordLength?: number;
    timeField?: string;
    timeSource?: MqttTimeSource;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
    commandTopic?: string;
    commandTemplate?: string;
    commands?: MqttCommandMessage[];
    reportTemplate?: string;
    qos: 0 | 1 | 2;
    points: MqttPoint[];
}
export interface MqttReportMessage {
    id: string;
    name: string;
    topic: string;
    reportTemplate: string;
    pointFields: { pointId: string; field: string }[];
    qos: 0 | 1 | 2;
    deviceCodeField?: string;
    identitySource?: 'bound' | 'payload' | 'topic';
    topicDeviceSegment?: number;
    timeField?: string;
    timeSource?: MqttTimeSource;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
}
export interface MqttCommandMessage {
    id: string;
    name: string;
    topic: string;
    template: string;
    requiredPointIds: string[];
    response?: MqttCommandResponse;
}
export interface MqttCommandResponse {
    topic: string;
    matchFields: string[];
    codeField: string;
    successCode: number;
    timeoutMs?: number;
}
export interface MqttTemplateDraft
    extends Pick<
        DeviceTypeCommonConfig,
        'derivedPoints' | 'pointVisibility' | 'parameters' | 'pointOrder' | 'storageIntervalSeconds'
    > {
    reports?: Pick<
        MqttReportMessage,
        'id' | 'name' | 'topic' | 'reportTemplate' | 'qos' | 'timeFormat' | 'timeSource'
    >[];
    identityProperty?: string;
    timeSource?: MqttTimeSource;
    topic: string;
    reportTemplate: string;
    commandTopic?: string;
    commandTemplate?: string;
    commands?: MqttCommandMessage[];
    qos: 0 | 1 | 2;
    storagePolicy: StoragePolicy;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
    points: MqttPoint[];
}
export interface MqttPreviewRequest {
    config: MqttConfig;
    topic: string;
    payload: string;
    deviceCode?: string;
    timezone?: string;
}
export interface MqttPreviewResult {
    records: {
        deviceCode: string;
        time: string;
        points: { id: string; name: string; value: string; unit: string }[];
        errors: string[];
    }[];
}
export type IndustrialProtocol = 'MC' | 'FINS' | 'DLT645';
export interface IndustrialPoint {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    unit?: string;
    dataType: ModbusDataType | 'BCD' | 'BCD_SIGNED' | 'HEX';
    area?: string;
    address?: number;
    bit?: number;
    byteOrder?: ModbusByteOrder;
    decimals?: number;
    identifier?: string;
    length?: number;
    digits?: number;
    writable?: boolean;
}
export interface IndustrialConfig extends DeviceTypeCommonConfig {
    connection: {
        frame?: '3E' | '4E';
        network?: number;
        station?: number;
        moduleIo?: number;
        multidrop?: number;
        monitoringTimer?: number;
        sourceNetwork?: number;
        sourceNode?: number;
        sourceUnit?: number;
        destinationNetwork?: number;
        destinationNode?: number;
        destinationUnit?: number;
        version?: '1997' | '2007';
        wakeupBytes?: number;
        writePassword?: string;
        operatorCode?: string;
    };
    points: IndustrialPoint[];
}
export type Dlt645PointCreateDto = Omit<IndustrialPoint, 'id'> & { visible?: boolean };
/** 历史数据存储策略：report 每次上报，change 数据变化时 */
export const STORAGE_POLICIES = ['report', 'change'] as const;
export type StoragePolicy = (typeof STORAGE_POLICIES)[number];
export interface DerivedPoint extends DerivedOutputConfig {
    id: string;
    name: string;
    group?: string;
    unit?: string;
    unitMode: 'fixed' | 'conditional';
    unitRules?: { condition: string; unit: string }[];
    sourceAlias?: string;
    kind: 'expression' | 'average' | 'minimum' | 'maximum';
    expression?: string;
    inputs: { alias: string; pointId: string }[];
    windowSeconds?: number;
    maxAgeSeconds: number;
    visible: boolean;
}
/** 设备类型基础设置中写入 config 的字段（名称、启用、备注写顶层） */
export interface DeviceTypeBasicConfig {
    /** 采集间隔（整数秒 1..3600），缺省 300；SL651、MQTT 为设备自报，无此字段 */
    readInterval?: number;
    /** 写入后快读时长（整数秒 0..3600，0 关闭），缺省 60；仅轮询协议 */
    commandFastReadDuration?: number;
    /** 写入后快读间隔（整数秒 1..3600），缺省 1；仅轮询协议 */
    commandFastReadInterval?: number;
    /** 历史数据存储策略，缺省 report */
    storagePolicy?: StoragePolicy;
    /** 存储间隔（整数秒 0..86400）：历史记录每 N 秒最多保存一条，0 不限 */
    storageIntervalSeconds?: number;
}
/** 基础设置的协议能力差异：是否有采集间隔、是否有写入后快读 */
export interface DeviceTypeBasicCapabilities {
    readInterval: boolean;
    commandFastRead: boolean;
}
export const DEVICE_TYPE_BASIC_CAPABILITIES: Record<ProtocolType, DeviceTypeBasicCapabilities> = {
    Modbus: { readInterval: true, commandFastRead: true },
    S7: { readInterval: true, commandFastRead: true },
    MC: { readInterval: true, commandFastRead: true },
    FINS: { readInterval: true, commandFastRead: true },
    DLT645: { readInterval: true, commandFastRead: true },
    ExternalIO: { readInterval: true, commandFastRead: false },
    SL651: { readInterval: false, commandFastRead: false },
    MQTT: { readInterval: false, commandFastRead: false },
};
/** 基础设置默认值：新增时初始化，编辑时回填缺省字段 */
export const DEVICE_TYPE_BASIC_DEFAULTS = {
    readInterval: 300,
    commandFastReadDuration: 60,
    commandFastReadInterval: 1,
    storagePolicy: 'report',
    storageIntervalSeconds: 0,
} as const satisfies Required<DeviceTypeBasicConfig>;
/** 基础设置数值字段的整数秒范围 */
export const DEVICE_TYPE_BASIC_LIMITS = {
    readInterval: { min: 1, max: 3600 },
    commandFastReadDuration: { min: 0, max: 3600 },
    commandFastReadInterval: { min: 1, max: 3600 },
    storageIntervalSeconds: { min: 0, max: 86400 },
} as const;
export const DEVICE_TYPE_NAME_MAX_LENGTH = 64;
export const DEVICE_TYPE_REMARK_MAX_LENGTH = 500;
/** 基础设置表单值：名称、启用、备注写顶层，其余写入 config */
export interface DeviceTypeBasicFormValues extends DeviceTypeBasicConfig {
    name: string;
    enabled: boolean;
    remark?: string;
    storagePolicy: StoragePolicy;
    storageIntervalSeconds: number;
}
/** 各协议 config 的公共部分 */
export interface DeviceTypeCommonConfig extends DeviceTypeBasicConfig {
    parameters?: DeviceParameterDefinition[];
    derivedPoints?: DerivedPoint[];
    /** 分组卡片展开后的 UUID 顺序：原生点位（SL651 为功能码）与派生值混排。 */
    pointOrder?: string[];
    pointVisibility?: Record<string, boolean>;
}
/** SL651 传输方向 */
export type SL651Direction = 'UP' | 'DOWN';
/** SL651 应答模式 */
export type SL651ResponseMode = 'M1' | 'M2' | 'M3' | 'M4';
/** SL651 编码类型 */
export type SL651EncodeType = 'BCD' | 'TIME_YYMMDDHHMMSS' | 'JPEG' | 'DICT' | 'HEX';
/** SL651 要素预设值选项 */
export interface SL651ElementOption {
    label: string;
    value: string;
}
/** SL651 字典映射类型 */
export type SL651DictMapType = 'VALUE' | 'BIT';
/** SL651 字典映射依赖条件 */
export interface SL651DictDependency {
    /** 依赖的位号 */
    bitIndex: string;
    /** 依赖位的期望值（"0"或"1"） */
    bitValue: string;
}
/** SL651 字典映射项 */
export interface SL651DictMapItem {
    /** 值或位号（VALUE模式下为值，BIT模式下为位号0-31） */
    key: string;
    /** 映射的文本 */
    label: string;
    /** 触发值（仅BIT模式使用，"0"或"1"，表示该位为此值时触发） */
    value?: string;
    /** 依赖条件（仅BIT模式使用，用于指定该位映射需要满足的其他位的条件） */
    dependsOn?: {
        /** 条件运算符：AND表示所有条件都必须满足，OR表示至少一个条件满足 */
        operator: 'AND' | 'OR';
        /** 条件列表 */
        conditions: SL651DictDependency[];
    };
}
/** SL651 字典配置 */
export interface SL651DictConfig {
    /** 映射类型 */
    mapType: SL651DictMapType;
    /** 映射项列表 */
    items: SL651DictMapItem[];
}
/** SL651 要素定义 */
export interface SL651Element {
    id: string;
    name: string;
    /** 要素分组名称；独立于功能码主卡片分组。 */
    group?: string;
    guideHex: string;
    positionMode?: 'GUIDE' | 'OFFSET';
    /** 从重组正文首字节（流水号）起算的零基字节偏移。 */
    byteOffset?: number;
    encode: SL651EncodeType;
    length: number;
    digits: number;
    unit?: string;
    remark?: string;
    /** 预设值选项（仅下行功能码要素使用） */
    options?: SL651ElementOption[];
    /** 字典配置（仅 DICT 编码类型使用） */
    dictConfig?: SL651DictConfig;
}
/** SL651 功能码定义 */
export interface SL651Func {
    id: string;
    funcCode: string;
    dir: SL651Direction;
    name: string;
    remark?: string;
    elements: SL651Element[];
    /** 应答要素（仅下行功能码使用，用于解析设备对下行指令的应答报文） */
    responseElements?: SL651Element[];
}
/** SL651 配置结构 */
export interface SL651Config extends DeviceTypeCommonConfig {
    responseMode?: SL651ResponseMode;
    funcs: SL651Func[];
}
/** Modbus 寄存器类型 */
export type ModbusRegisterType =
    | 'COIL' // 线圈（读01/写05/写多个15）
    | 'DISCRETE_INPUT' // 离散输入（只读02）
    | 'HOLDING_REGISTER' // 保持寄存器（读03/写06/写多个16）
    | 'INPUT_REGISTER'; // 输入寄存器（只读04）
/** Modbus 数据类型 */
export type ModbusDataType =
    | 'BOOL'
    | 'INT16'
    | 'UINT16'
    | 'INT32'
    | 'UINT32'
    | 'FLOAT32'
    | 'INT64'
    | 'UINT64'
    | 'DOUBLE';
/** Modbus 字节序 */
export type ModbusByteOrder =
    | 'BIG_ENDIAN'
    | 'LITTLE_ENDIAN'
    | 'BIG_ENDIAN_BYTE_SWAP'
    | 'LITTLE_ENDIAN_BYTE_SWAP';
/** Modbus 字典映射项 */
export interface ModbusDictMapItem {
    /** 数值 */
    key: string;
    /** 映射文本 */
    label: string;
}
/** Modbus 字典配置 */
export interface ModbusDictConfig {
    /** 映射项列表 */
    items: ModbusDictMapItem[];
}
/** Modbus 寄存器定义 */
export interface ModbusRegister {
    /** 唯一 ID */
    id: string;
    /** 寄存器名称 */
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    /** 寄存器类型 */
    registerType: ModbusRegisterType;
    /** 寄存器地址（十进制） */
    address: number;
    /** 数据类型 */
    dataType: ModbusDataType;
    /** 字节序；未配置时继承设备配置 */
    byteOrder?: ModbusByteOrder;
    /** 寄存器数量（根据数据类型自动计算） */
    quantity: number;
    /** 单位 */
    unit?: string;
    /** 小数位数（仅 FLOAT32/DOUBLE 生效，-1 或 undefined 表示不限制） */
    decimals?: number;
    /** 是否可写（仅可写寄存器支持下发写操作） */
    writable?: boolean;
    /** 字典配置 */
    dictConfig?: ModbusDictConfig;
    /** 备注 */
    remark?: string;
}
/** Modbus 配置结构 */
export interface ModbusPacketConfig {
    /** 组包地址间隙（两个寄存器地址差 <= 该值时可合并） */
    mergeGap?: number;
    /** 单包最大寄存器数量（字寄存器，1-125） */
    maxQuantity?: number;
}
/** Modbus 配置结构 */
export interface ModbusConfig extends DeviceTypeCommonConfig {
    /** 字节序 */
    byteOrder: ModbusByteOrder;
    /** 组包配置 */
    packet?: ModbusPacketConfig;
    /** 寄存器列表 */
    registers: ModbusRegister[];
}
/** S7 连接类型 */
export type S7ConnectionType = 'PG' | 'OP' | 'S7_BASIC';
/** S7 连接模式 */
export type S7ConnectionMode = 'RACK_SLOT' | 'TSAP';
/** S7 连接探测模式 */
export type S7ProbeMode = 'STANDARD' | 'COMPATIBLE' | 'AUTO';
/** S7 PLC 型号 */
export type S7PlcModel = 'S7-200' | 'S7-300' | 'S7-400' | 'S7-1200' | 'S7-1500';
/** S7 区域类型 */
export type S7AreaType = 'DB' | 'V' | 'MK' | 'PE' | 'PA' | 'CT' | 'TM';
/** S7 数据类型 */
export type S7AreaDataType =
    | 'BOOL'
    | 'INT8'
    | 'UINT8'
    | 'INT16'
    | 'UINT16'
    | 'INT32'
    | 'UINT32'
    | 'FLOAT'
    | 'LREAL'
    | 'STRING';
/** S7 区域定义 */
export interface S7Area {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    area: S7AreaType;
    dataType?: S7AreaDataType;
    dbNumber?: number;
    start: number;
    startBit?: number;
    size: number;
    /** 单位 */
    unit?: string;
    /** 小数位数（-1 或 undefined 表示原始值不处理） */
    decimals?: number;
    writable?: boolean;
    remark?: string;
}
/** S7 连接配置（连接地址由链路决定） */
export interface S7Connection {
    mode?: S7ConnectionMode;
    rack?: number;
    slot?: number;
    localTSAP?: string;
    remoteTSAP?: string;
    connectionType?: S7ConnectionType;
    probeMode?: S7ProbeMode;
    handshakeTimeout?: number;
    directProbeTimeout?: number;
}
/** S7 配置结构 */
export interface S7Config extends DeviceTypeCommonConfig {
    deviceType: string;
    plcModel: S7PlcModel;
    connection: S7Connection;
    areas: S7Area[];
}
/** 协议配置项 */
export interface ProtocolConfigItem {
    id: string;
    protocol: ProtocolType;
    name: string;
    enabled: boolean;
    config:
        | SL651Config
        | ModbusConfig
        | S7Config
        | IndustrialConfig
        | MqttConfig
        | ExternalIoConfig
        | Record<string, unknown>;
    remark?: string;
    created_at?: string;
    updated_at?: string;
}
/** 协议配置选项（下拉列表） */
export interface ProtocolConfigOption {
    id: string;
    name: string;
    identityProperty?: string;
    parameters?: DeviceParameterDefinition[];
}
/** 协议配置查询参数 */
export interface ProtocolConfigQuery extends PageParams {
    protocol?: ProtocolType;
}
/** 创建协议配置 DTO */
export interface CreateProtocolConfigDto {
    protocol: ProtocolType;
    name: string;
    enabled?: boolean;
    config:
        | SL651Config
        | ModbusConfig
        | S7Config
        | IndustrialConfig
        | MqttConfig
        | ExternalIoConfig
        | Record<string, unknown>;
    remark?: string;
}
/** 更新协议配置 DTO */
export interface UpdateProtocolConfigDto {
    name?: string;
    enabled?: boolean;
    config?:
        | SL651Config
        | ModbusConfig
        | S7Config
        | IndustrialConfig
        | MqttConfig
        | ExternalIoConfig
        | Record<string, unknown>;
    remark?: string;
}
/** 协议配置命名空间 */
export namespace Protocol {
    export type Type = ProtocolType;
    export type Item = ProtocolConfigItem;
    export type Option = ProtocolConfigOption;
    export type Query = ProtocolConfigQuery;
    export type CreateDto = CreateProtocolConfigDto;
    export type UpdateDto = UpdateProtocolConfigDto;
}
/** SL651 命名空间 */
export namespace SL651 {
    export type Direction = SL651Direction;
    export type EncodeType = SL651EncodeType;
    export type Element = SL651Element;
    export type Func = SL651Func;
    export type Config = SL651Config;
    export type DictMapItem = SL651DictMapItem;
}
/** Modbus 命名空间 */
export namespace Modbus {
    export type RegisterType = ModbusRegisterType;
    export type DataType = ModbusDataType;
    export type ByteOrder = ModbusByteOrder;
    export type PacketConfig = ModbusPacketConfig;
    export type Register = ModbusRegister;
    export type Config = ModbusConfig;
}
/** S7 命名空间 */
export namespace S7 {
    export type ConnectionMode = S7ConnectionMode;
    export type ConnectionType = S7ConnectionType;
    export type ProbeMode = S7ProbeMode;
    export type PlcModel = S7PlcModel;
    export type AreaType = S7AreaType;
    export type AreaDataType = S7AreaDataType;
    export type Area = S7Area;
    export type Connection = S7Connection;
    export type Config = S7Config;
}

export interface GroupSection<T> {
    key: string;
    label: string;
    count: number;
    items: T[];
    firstIndex: number;
}

export type SaveProtocolConfigParams =
    | (Protocol.CreateDto & {
          id?: undefined;
      })
    | (Protocol.UpdateDto & {
          id: string;
          protocol?: Protocol.Type;
      });

export interface RegisterGroupSection {
    key: string;
    label: string;
    count: number;
    registers: Modbus.Register[];
    typeCounts: Record<Modbus.RegisterType, number>;
}

export interface DeviceTypeModalRef {
    open: (mode: 'create' | 'edit', data?: Protocol.Item) => void;
}

export interface RegisterModalRef {
    open: (mode: 'create' | 'edit', typeId: string, register?: Modbus.Register) => void;
}

/** S7 设备类型表单值：基础设置 + 连接参数 */
export interface S7DeviceTypeFormValues extends DeviceTypeBasicFormValues {
    plcModel: S7.PlcModel;
    connectionMode: S7.ConnectionMode;
    connectionType: S7.ConnectionType;
    rack: number;
    slot: number;
    localTSAP: string;
    remoteTSAP: string;
    probeMode: S7.ProbeMode;
    handshakeTimeout: number;
    directProbeTimeout: number;
}

export type PlcConnectionPreset = {
    value: S7.PlcModel;
    label: string;
    mode: S7.ConnectionMode;
    rack: number;
    slot: number;
    localTSAP: string;
    remoteTSAP: string;
};

export interface FormCondition {
    bitIndex?: string;
    bitValue?: string;
}

export interface FormMapItem {
    key?: string;
    label?: string;
    value?: string;
    dependsOn?: {
        operator?: 'AND' | 'OR';
        conditions?: FormCondition[];
    };
}

/** 导出配置项（不含 id/时间戳） */
export interface ProtocolExportItem {
    protocol: Protocol.Type;
    name: string;
    enabled: boolean;
    config: Protocol.Item['config'];
    remark?: string;
}
/** 导入结果 */
export interface ProtocolImportResult {
    total: number;
    success: number;
    renamed: string[];
    failed: {
        name: string;
        reason: string;
    }[];
}

export interface ExpressionValidateRequest {
    expression: string;
    variables: string[];
}

export interface ExpressionTestRequest {
    expression: string;
    inputs: { alias: string; value: number }[];
    unit: string;
    unitRules: { condition: string; unit: string }[];
}
/** requiredFunctionLevel：公式（含单位条件）所需的公式函数级别，2 为扩展函数库。 */
export interface ExpressionTestResult {
    value: number;
    unit: string;
    matchedRule: number;
    requiredFunctionLevel: number;
}
export interface ExpressionValidateResult {
    requiredFunctionLevel: number;
}
