import type { DerivedPoint } from '@/utils/derived_point';

export interface DeviceParameterDefinition {
    name: string;
    dataType: 'STRING' | 'DOUBLE' | 'BOOL' | 'JSON';
}

/** 历史数据存储策略：report 每次上报，change 数据变化时 */
export const STORAGE_POLICIES = ['report', 'change'] as const;
export type StoragePolicy = (typeof STORAGE_POLICIES)[number];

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

/** 各协议 config 的公共部分 */
export interface DeviceTypeCommonConfig extends DeviceTypeBasicConfig {
    parameters?: DeviceParameterDefinition[];
    derivedPoints?: DerivedPoint[];
    /** 分组卡片展开后的 UUID 顺序：原生点位（SL651 为功能码）与派生值混排。 */
    pointOrder?: string[];
    pointVisibility?: Record<string, boolean>;
}

/** 基础设置表单值：名称、启用、备注写顶层，其余写入 config */
export interface DeviceTypeBasicFormValues extends DeviceTypeBasicConfig {
    name: string;
    enabled: boolean;
    remark?: string;
    storagePolicy: StoragePolicy;
    storageIntervalSeconds: number;
}
