import type { DeviceTypeCommonConfig } from '../shared/device_type.types';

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
