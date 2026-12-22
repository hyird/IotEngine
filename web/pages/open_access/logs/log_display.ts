export const LOG_DIRECTION_OPTIONS = [
    { label: '主动调用', value: 'pull' },
    { label: '事件推送', value: 'push' },
] as const;
export const LOG_STATUS_OPTIONS = [
    { label: '成功', value: 'success' },
    { label: '失败', value: 'failed' },
] as const;
export const LOG_ACTION_OPTIONS = [
    { label: '设备列表', value: 'device-list' },
    { label: '实时查询', value: 'realtime' },
    { label: '历史查询', value: 'history' },
    { label: '控制下发', value: 'command' },
    { label: '告警查询', value: 'alert' },
    { label: 'Webhook 推送', value: 'webhook' },
    { label: 'MQTT 推送', value: 'mqtt' },
];

export function actionLabel(action: string) {
    return LOG_ACTION_OPTIONS.find((item) => item.value === action)?.label ?? action;
}
export function formatPayload(payload?: Record<string, unknown>) {
    if (!payload || Object.keys(payload).length === 0) return '';
    return JSON.stringify(payload, null, 2);
}
