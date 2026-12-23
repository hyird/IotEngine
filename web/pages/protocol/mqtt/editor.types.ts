import type { ProtocolConfigItem } from '../protocol.types';
import type { DeviceTypeCommonConfig, StoragePolicy } from '../shared/device_type.types';
import type {
    MqttCommandMessage,
    MqttPoint,
    MqttReportMessage,
    MqttTimeSource,
} from './mqtt.types';

export interface MqttTemplateDraft
    extends Pick<
        DeviceTypeCommonConfig,
        'derivedPoints' | 'pointVisibility' | 'parameters' | 'pointOrder' | 'storageIntervalSeconds'
    > {
    reports?: Pick<
        MqttReportMessage,
        'id' | 'name' | 'topic' | 'reportTemplate' | 'qos' | 'timeFormat' | 'timeSource'
    >[];
    identityProperty?: string;
    timeSource?: MqttTimeSource;
    topic: string;
    reportTemplate: string;
    commandTopic?: string;
    commandTemplate?: string;
    commands?: MqttCommandMessage[];
    qos: MqttReportMessage['qos'];
    storagePolicy: StoragePolicy;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
    points: MqttPoint[];
}

export interface MqttEditorSeed {
    editing?: ProtocolConfigItem<'MQTT'>;
    draft: MqttTemplateDraft;
    initialTab: string;
    pointId?: string;
}

export interface MessageEditorProps {
    points: MqttPoint[];
    properties: NonNullable<MqttTemplateDraft['parameters']>;
    disabled: boolean;
    validateMessages: () => void;
}
