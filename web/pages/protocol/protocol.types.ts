import type { ExternalIoConfig } from './external_io/external_io.types';
import type { IndustrialConfig } from './industrial/industrial.types';
import type { ModbusConfig } from './modbus/modbus.types';
import type { MqttConfig } from './mqtt/mqtt.types';
import type { S7Config } from './s7/s7.types';
import type { DeviceParameterDefinition, DeviceTypeCommonConfig } from './shared/device_type.types';
import type { SL651Config } from './sl651/sl651.types';

interface ProtocolConfigMap {
    SL651: SL651Config;
    Modbus: ModbusConfig;
    S7: S7Config;
    MC: IndustrialConfig;
    FINS: IndustrialConfig;
    DLT645: IndustrialConfig;
    MQTT: MqttConfig;
    ExternalIO: ExternalIoConfig;
}
export type ProtocolType = keyof ProtocolConfigMap;

/** 链路和告警可选的采集协议；ExternalIO 只用于设备配置。 */
export const ACQUISITION_PROTOCOLS = [
    'SL651',
    'Modbus',
    'S7',
    'MC',
    'FINS',
    'DLT645',
    'MQTT',
] as const satisfies readonly ProtocolType[];
export type AcquisitionProtocolType = (typeof ACQUISITION_PROTOCOLS)[number];

/** 创建时按 protocol 区分 config，enabled 由服务端补缺省值。 */
export type CreateProtocolConfigDto<P extends ProtocolType = ProtocolType> = {
    name: string;
    enabled?: boolean;
    remark?: string;
} & (P extends ProtocolType ? { protocol: P; config: ProtocolConfigMap[P] } : never);

export type ProtocolConfigItem<P extends ProtocolType = ProtocolType> =
    CreateProtocolConfigDto<P> & {
        id: string;
        enabled: boolean;
        created_at?: string;
        updated_at?: string;
    };

/** 协议配置选项（下拉列表） */
export interface ProtocolConfigOption {
    id: string;
    name: string;
    identityProperty?: string;
    parameters?: DeviceParameterDefinition[];
}

export interface ProtocolConfigFilter<P extends ProtocolType = ProtocolType> {
    protocol?: P;
}

export interface ProtocolConfigPageParams<P extends ProtocolType = ProtocolType>
    extends ProtocolConfigFilter<P> {
    page: number;
    pageSize: number;
}

export interface UpdateProtocolConfigDto {
    name?: string;
    enabled?: boolean;
    config?:
        | Partial<DeviceTypeCommonConfig>
        | ProtocolConfigMap[ProtocolType]
        | Record<string, unknown>;
    remark?: string;
}

export type SaveProtocolConfigParams =
    | (CreateProtocolConfigDto & { id?: undefined })
    | (UpdateProtocolConfigDto & { id: string; protocol?: ProtocolType });
