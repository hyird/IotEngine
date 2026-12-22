import type { DeviceTypeCommonConfig } from '../shared/device_type.types';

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
