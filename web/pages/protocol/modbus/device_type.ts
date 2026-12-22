import { getDeviceTypeBasicFormValues } from '../shared/device_type';
import type { ModbusConfig, ModbusPacketConfig } from './modbus.types';

const DEFAULT_PACKET_MERGE_GAP = 100;

const DEFAULT_PACKET_MAX_QUANTITY = 125;

/** 设备类型表单的默认值，也用于兼容缺少新字段的历史配置。 */
export const getModbusDeviceTypeFormValues = (data?: {
    name?: string;
    enabled?: boolean;
    remark?: string;
    config?: Partial<ModbusConfig>;
}) => {
    const config = data?.config;
    const packet = normalizePacketConfig(config?.packet);
    return {
        ...getDeviceTypeBasicFormValues('Modbus', data),
        byteOrder: config?.byteOrder ?? 'BIG_ENDIAN',
        packetMergeGap: packet.mergeGap,
        packetMaxQuantity: packet.maxQuantity,
    };
};

export const normalizePacketConfig = (
    packet?: ModbusPacketConfig
): Required<ModbusPacketConfig> => {
    const mergeGapRaw = Number(packet?.mergeGap);
    const maxQuantityRaw = Number(packet?.maxQuantity);
    const mergeGap = Number.isFinite(mergeGapRaw)
        ? Math.min(2000, Math.max(0, Math.floor(mergeGapRaw)))
        : DEFAULT_PACKET_MERGE_GAP;
    const maxQuantity = Number.isFinite(maxQuantityRaw)
        ? Math.min(125, Math.max(1, Math.floor(maxQuantityRaw)))
        : DEFAULT_PACKET_MAX_QUANTITY;
    return { mergeGap, maxQuantity };
};
