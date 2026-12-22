import type { DeviceTypeCommonConfig } from '../shared/device_type.types';

/** SL651 传输方向 */
type SL651Direction = 'UP' | 'DOWN';

/** SL651 应答模式 */
type SL651ResponseMode = 'M1' | 'M2' | 'M3' | 'M4';

/** SL651 编码类型 */
export type SL651EncodeType = 'BCD' | 'TIME_YYMMDDHHMMSS' | 'JPEG' | 'DICT' | 'HEX';

/** SL651 要素预设值选项 */
interface SL651ElementOption {
    label: string;
    value: string;
}

/** SL651 字典映射类型 */
export type SL651DictMapType = 'VALUE' | 'BIT';

/** SL651 字典映射依赖条件 */
interface SL651DictDependency {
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
interface SL651DictConfig {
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
    /** 引导符为十六进制字符串，固定位置为从重组正文起算的零基字节偏移。 */
    position: string | number;
    positionMode?: 'GUIDE' | 'OFFSET';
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
