import type { DeviceTypeCommonConfig } from '../shared/device_type.types';
import type { RegisterByteOrder, RegisterDataType } from '../shared/register.types';

/** Modbus 寄存器类型 */
export type ModbusRegisterType =
    | 'COIL' // 线圈（读01/写05/写多个15）
    | 'DISCRETE_INPUT' // 离散输入（只读02）
    | 'HOLDING_REGISTER' // 保持寄存器（读03/写06/写多个16）
    | 'INPUT_REGISTER'; // 输入寄存器（只读04）

/** Modbus 字典映射项 */
interface ModbusDictMapItem {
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
    dataType: RegisterDataType;
    /** 字节序；未配置时继承设备配置 */
    byteOrder?: RegisterByteOrder;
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

/** Modbus 组包配置 */
export interface ModbusPacketConfig {
    /** 组包地址间隙（两个寄存器地址差 <= 该值时可合并） */
    mergeGap?: number;
    /** 单包最大寄存器数量（字寄存器，1-125） */
    maxQuantity?: number;
}

/** Modbus 配置结构 */
export interface ModbusConfig extends DeviceTypeCommonConfig {
    /** 字节序 */
    byteOrder: RegisterByteOrder;
    /** 组包配置 */
    packet?: ModbusPacketConfig;
    /** 寄存器列表 */
    registers: ModbusRegister[];
}
