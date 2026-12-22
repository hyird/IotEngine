import type { S7 } from '../protocol.types';
import type { DeviceTypeBasicFormValues } from '../shared/device_type.types';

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
