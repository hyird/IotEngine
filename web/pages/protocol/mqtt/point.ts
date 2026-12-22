import type { MqttPoint } from '../protocol.types';

export const MQTT_POINT_TYPES = [
    { value: 'DOUBLE', label: '数值' },
    { value: 'BOOL', label: '布尔' },
    { value: 'STRING', label: '文本' },
];

export const EMPTY_MQTT_POINTS: MqttPoint[] = [];
