import { ACQUISITION_PROTOCOLS, type ProtocolType } from '../protocol.types';
import type { DeviceTypeBasicCapabilities, DeviceTypeBasicConfig } from './device_type.types';

export const CONFIG_PROTOCOL_TYPES = [...ACQUISITION_PROTOCOLS, 'ExternalIO'] as const;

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
