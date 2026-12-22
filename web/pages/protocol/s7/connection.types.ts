import type { DeviceTypeBasicFormValues } from '../shared/device_type.types';
import type { S7ConnectionMode, S7ConnectionType, S7PlcModel, S7ProbeMode } from './s7.types';

/** S7 设备类型表单值：基础设置 + 连接参数 */
export interface S7DeviceTypeFormValues extends DeviceTypeBasicFormValues {
    plcModel: S7PlcModel;
    connectionMode: S7ConnectionMode;
    connectionType: S7ConnectionType;
    rack: number;
    slot: number;
    localTSAP: string;
    remoteTSAP: string;
    probeMode: S7ProbeMode;
    handshakeTimeout: number;
    directProbeTimeout: number;
}

export type PlcConnectionPreset = {
    value: S7PlcModel;
    label: string;
    mode: S7ConnectionMode;
    rack: number;
    slot: number;
    localTSAP: string;
    remoteTSAP: string;
};
