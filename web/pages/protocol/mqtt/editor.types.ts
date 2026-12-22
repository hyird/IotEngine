import type {
    DeviceTypeCommonConfig,
    MqttCommandMessage,
    MqttPoint,
    MqttReportMessage,
    MqttTimeSource,
    Protocol,
    StoragePolicy,
} from '../protocol.types';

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
    qos: 0 | 1 | 2;
    storagePolicy: StoragePolicy;
    timeFormat?: 'unix_ms' | 'unix_s' | 'iso8601';
    points: MqttPoint[];
}

export interface MqttEditorSeed {
    editing?: Protocol.ItemFor<'MQTT'>;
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
