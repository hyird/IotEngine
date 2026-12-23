import type { DeviceTypeCommonConfig, StoragePolicy } from '../shared/device_type.types';

export interface MqttPoint {
    id: string;
    name: string;
    /** 分组名称；支持组内混排与跨组拖动。 */
    group?: string;
    field: string;
    dataType: 'BOOL' | 'STRING' | 'DOUBLE';
    unit?: string;
    writable?: boolean;
    enumValues?: { input: string; output: string }[];
}

export type MqttTimeSource = 'payload' | 'received';

export const MQTT_SUBSCRIPTION_QOS = [1, 2] as const;

export interface MqttConfig extends DeviceTypeCommonConfig {
    identityProperty: string;
    reports?: MqttReportMessage[];
    storagePolicy: StoragePolicy;
    topic: string;
    recordsPath?: string;
    deviceCodeField?: string;
    identitySource?: 'bound' | 'payload' | 'topic';
    topicDeviceSegment?: number;
    payloadFormat?: 'json' | 'text' | 'binary';
    delimiter?: string;
    recordDelimiter?: string;
    recordLength?: number;
    timeField?: string;
    timeSource?: MqttTimeSource;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
    commandTopic?: string;
    commandTemplate?: string;
    commands?: MqttCommandMessage[];
    reportTemplate?: string;
    qos: (typeof MQTT_SUBSCRIPTION_QOS)[number];
    points: MqttPoint[];
}

export interface MqttReportMessage {
    id: string;
    name: string;
    topic: string;
    reportTemplate: string;
    pointFields: { pointId: string; field: string }[];
    qos: (typeof MQTT_SUBSCRIPTION_QOS)[number];
    deviceCodeField?: string;
    identitySource?: 'bound' | 'payload' | 'topic';
    topicDeviceSegment?: number;
    timeField?: string;
    timeSource?: MqttTimeSource;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
}

export interface MqttCommandMessage {
    id: string;
    name: string;
    topic: string;
    template: string;
    requiredPointIds: string[];
    response?: MqttCommandResponse;
}

interface MqttCommandResponse {
    topic: string;
    matchFields: string[];
    codeField: string;
    successCode: number;
    timeoutMs?: number;
}

export interface MqttPreviewRequest {
    config: MqttConfig;
    topic: string;
    payload: string;
    deviceCode?: string;
    timezone?: string;
}

export interface MqttPreviewResult {
    records: {
        deviceCode: string;
        time: string;
        points: { id: string; name: string; value: string; unit: string }[];
        errors: string[];
    }[];
}
