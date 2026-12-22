import { buildDeviceTypeBasicConfig, getDeviceTypeBasicFormValues } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_DEFAULTS } from '../shared/device_type.defaults';
import type { PlcConnectionPreset, S7DeviceTypeFormValues } from './connection.types';
import { formatTsapValue } from './s7.schema';
import type {
    S7Config,
    S7Connection,
    S7ConnectionMode,
    S7ConnectionType,
    S7PlcModel,
} from './s7.types';

export const defaultConfig = (): S7Config => ({
    deviceType: '',
    plcModel: 'S7-1200',
    connection: {
        mode: 'RACK_SLOT',
        rack: 0,
        slot: 1,
        connectionType: 'PG',
        probeMode: 'STANDARD',
        handshakeTimeout: 5000,
        directProbeTimeout: 5000,
    },
    ...buildDeviceTypeBasicConfig('S7', DEVICE_TYPE_BASIC_DEFAULTS),
    areas: [],
});

export const plcModelOptions: PlcConnectionPreset[] = [
    {
        value: 'S7-200',
        label: 'S7-200',
        mode: 'TSAP',
        rack: 0,
        slot: 1,
        localTSAP: '4D57',
        remoteTSAP: '4D57',
    },
    {
        value: 'S7-300',
        label: 'S7-300',
        mode: 'RACK_SLOT',
        rack: 0,
        slot: 2,
        localTSAP: '0100',
        remoteTSAP: '0102',
    },
    {
        value: 'S7-400',
        label: 'S7-400',
        mode: 'RACK_SLOT',
        rack: 0,
        slot: 3,
        localTSAP: '0100',
        remoteTSAP: '0103',
    },
    {
        value: 'S7-1200',
        label: 'S7-1200',
        mode: 'RACK_SLOT',
        rack: 0,
        slot: 1,
        localTSAP: '0100',
        remoteTSAP: '0101',
    },
    {
        value: 'S7-1500',
        label: 'S7-1500',
        mode: 'RACK_SLOT',
        rack: 0,
        slot: 1,
        localTSAP: '0100',
        remoteTSAP: '0101',
    },
];

export const getPlcPreset = (plcModel: S7PlcModel) =>
    plcModelOptions.find((option) => option.value === plcModel) ??
    plcModelOptions.find((option) => option.value === 'S7-1200') ??
    plcModelOptions[0];

const getConnectionTypeCode = (connectionType?: S7ConnectionType) => {
    if (connectionType === 'OP') return 0x02;
    if (connectionType === 'S7_BASIC') return 0x03;
    return 0x01;
};

export const buildRemoteTsapFromRackSlot = (
    rack: number,
    slot: number,
    connectionType?: S7ConnectionType
) =>
    ((getConnectionTypeCode(connectionType) << 8) + rack * 0x20 + slot)
        .toString(16)
        .toUpperCase()
        .padStart(4, '0');

const inferConnectionMode = (plcModel: S7PlcModel, connection?: S7Connection): S7ConnectionMode => {
    if (plcModel === 'S7-200') {
        return 'TSAP';
    }
    if (connection?.mode === 'TSAP' || connection?.mode === 'RACK_SLOT') {
        return connection.mode;
    }
    if (connection?.localTSAP || connection?.remoteTSAP) {
        return 'TSAP';
    }
    return getPlcPreset(plcModel).mode;
};

export const getConnectionFormValues = (plcModel: S7PlcModel, connection?: S7Connection) => {
    const preset = getPlcPreset(plcModel);
    const connectionMode = inferConnectionMode(plcModel, connection);
    const connectionType = connection?.connectionType ?? 'PG';
    const rack = connection?.rack ?? preset.rack;
    const slot = connection?.slot ?? preset.slot;
    const localTSAP =
        formatTsapValue(connection?.localTSAP) ??
        (connectionMode === 'TSAP' && preset.mode === 'TSAP' ? preset.localTSAP : '0100');
    const remoteTSAP =
        formatTsapValue(connection?.remoteTSAP) ??
        (connectionMode === 'TSAP' && preset.mode === 'TSAP'
            ? preset.remoteTSAP
            : buildRemoteTsapFromRackSlot(rack, slot, connectionType));
    return {
        connectionMode,
        connectionType,
        rack,
        slot,
        localTSAP,
        remoteTSAP,
        probeMode: connection?.probeMode ?? 'STANDARD',
        handshakeTimeout: connection?.handshakeTimeout ?? 5000,
        directProbeTimeout: connection?.directProbeTimeout ?? 5000,
    };
};

/** 设备类型表单默认值与编辑回填值。 */
export const getS7DeviceTypeFormValues = (data?: {
    name?: string;
    enabled?: boolean;
    remark?: string;
    config?: Partial<S7Config>;
}): S7DeviceTypeFormValues => {
    const config = data?.config;
    const plcModel = config?.plcModel ?? 'S7-1200';
    return {
        ...getDeviceTypeBasicFormValues('S7', data),
        plcModel,
        ...getConnectionFormValues(plcModel, config?.connection),
    };
};

export const buildConnectionConfig = (values: S7DeviceTypeFormValues): S7Connection => {
    const preset = getPlcPreset(values.plcModel);
    const forceTsap = values.plcModel === 'S7-200' || values.connectionMode === 'TSAP';
    if (forceTsap) {
        return {
            mode: 'TSAP',
            connectionType: values.connectionType,
            rack: undefined,
            slot: undefined,
            localTSAP: formatTsapValue(values.localTSAP) ?? preset.localTSAP,
            remoteTSAP: formatTsapValue(values.remoteTSAP) ?? preset.remoteTSAP,
            probeMode: values.probeMode,
            handshakeTimeout: values.handshakeTimeout,
            directProbeTimeout: values.directProbeTimeout,
        };
    }
    return {
        mode: 'RACK_SLOT',
        connectionType: values.connectionType,
        rack: values.rack,
        slot: values.slot,
        localTSAP: undefined,
        remoteTSAP: undefined,
        probeMode: values.probeMode,
        handshakeTimeout: values.handshakeTimeout,
        directProbeTimeout: values.directProbeTimeout,
    };
};

export const connectionTypeOptions: {
    value: S7ConnectionType;
    label: string;
}[] = [
    { value: 'PG', label: 'PG' },
    { value: 'OP', label: 'OP' },
    { value: 'S7_BASIC', label: 'S7BASIC' },
];

const connectionModeOptions: {
    value: S7ConnectionMode;
    label: string;
}[] = [
    { value: 'RACK_SLOT', label: 'Rack/Slot' },
    { value: 'TSAP', label: 'TSAP' },
];

export const getConnectionModeOptions = (
    plcModel?: S7PlcModel
): {
    value: S7ConnectionMode;
    label: string;
}[] => (plcModel === 'S7-200' ? [{ value: 'TSAP', label: 'TSAP' }] : connectionModeOptions);

export const connectionTypeTips: Record<S7ConnectionType, string> = {
    PG: 'PG（编程）模式，常用于本地接线连接与离线调试',
    OP: 'OP（操作）模式，适合上位机常态采集场景',
    S7_BASIC: 'S7 Basic，兼容部分第三方网关的轻量模式',
};

const connectionModeTips: Record<S7ConnectionMode, string> = {
    RACK_SLOT: '常规西门子 PLC 连接方式，适合 S7-300/400/1200/1500 等场景',
    TSAP: '直接指定本地/远端 TSAP，适合 S7-200、CP243 或需要手工指定 TSAP 的场景',
};

export const getConnectionModeTip = (plcModel?: S7PlcModel, connectionMode?: S7ConnectionMode) => {
    if (plcModel === 'S7-200') {
        return 'S7-200 仅支持 TSAP 连接模式';
    }
    return connectionModeTips[connectionMode || 'RACK_SLOT'];
};

export const getConnectionTypeLabel = (connectionType?: S7ConnectionType) =>
    connectionTypeOptions.find((item) => item.value === connectionType)?.label || 'PG';

export const getConnectionModeLabel = (connectionMode?: S7ConnectionMode) =>
    connectionModeOptions.find((item) => item.value === connectionMode)?.label || 'Rack/Slot';
