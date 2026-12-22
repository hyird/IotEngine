import { Descriptions, Drawer, Space, Tag, Typography } from 'antd';
import { formatDateTime } from '@/utils/date_time';
import { eventMeta } from '../delivery/events';
import { renderDeviceIdentity } from '../keys/device_scope';
import type { Access } from '../open_access.types';
import { actionLabel, formatPayload } from './log_display';

function JsonPayloadCard({
    title,
    content,
    emptyText = '暂无内容',
}: {
    title: string;
    content?: string;
    emptyText?: string;
}) {
    return (
        <div className="rounded-xl border border-slate-200 bg-slate-50 p-4">
            <div className="mb-3 text-sm font-medium text-slate-800">{title}</div>
            {content ? (
                <Typography.Paragraph
                    copyable={{ text: content, tooltips: ['复制内容', '已复制'] }}
                    className="!mb-0 max-h-[360px] overflow-auto whitespace-pre-wrap rounded-lg bg-slate-950 p-3 font-mono text-xs !text-slate-100"
                >
                    {content}
                </Typography.Paragraph>
            ) : (
                <div className="rounded-lg bg-white px-3 py-6 text-center text-sm text-slate-400">
                    {emptyText}
                </div>
            )}
        </div>
    );
}

export function AccessLogDetailDrawer({
    open,
    selectedLog,
    deviceMap,
    onClose,
    afterClose,
}: {
    open: boolean;
    selectedLog: Access.LogItem | null;
    deviceMap: ReadonlyMap<string, Access.DeviceOption>;
    onClose: () => void;
    afterClose?: () => void;
}) {
    const selectedRequest = formatPayload(selectedLog?.requestPayload);
    const selectedResponse = formatPayload(selectedLog?.responsePayload);
    const selectedEvent = eventMeta(selectedLog?.eventType);
    return (
        <Drawer
            title="调用记录详情"
            open={open}
            size={880}
            styles={{ wrapper: { maxWidth: '100vw' } }}
            destroyOnHidden
            onClose={onClose}
            afterOpenChange={(visible) => {
                if (!visible) afterClose?.();
            }}
        >
            {selectedLog && (
                <div className="space-y-4">
                    <Descriptions
                        bordered
                        size="small"
                        column={{ xs: 1, sm: 2 }}
                        items={[
                            {
                                key: 'createdAt',
                                label: '时间',
                                children: formatDateTime(selectedLog.createdAt),
                            },
                            {
                                key: 'status',
                                label: '结果',
                                children: (
                                    <Space size={8} wrap>
                                        <Tag
                                            color={
                                                selectedLog.status === 'success'
                                                    ? 'success'
                                                    : 'error'
                                            }
                                        >
                                            {selectedLog.status === 'success' ? '成功' : '失败'}
                                        </Tag>
                                        <span>
                                            {selectedLog.action === 'mqtt'
                                                ? 'MQTT / QoS 1'
                                                : `HTTP ${selectedLog.httpStatus ?? '--'}`}
                                        </span>
                                    </Space>
                                ),
                            },
                            {
                                key: 'accessKey',
                                label: '调用配置',
                                children: selectedLog.accessKeyName ?? '--',
                            },
                            {
                                key: 'webhook',
                                label: '推送配置',
                                children: selectedLog.mqttName ?? selectedLog.webhookName ?? '--',
                            },
                            {
                                key: 'direction',
                                label: '来源',
                                children: (
                                    <Tag
                                        color={selectedLog.direction === 'pull' ? 'blue' : 'purple'}
                                    >
                                        {selectedLog.direction === 'pull' ? '主动调用' : '事件推送'}
                                    </Tag>
                                ),
                            },
                            {
                                key: 'action',
                                label: '动作',
                                children: actionLabel(selectedLog.action),
                            },
                            {
                                key: 'eventType',
                                label: '事件',
                                children: selectedLog.eventType ? (
                                    <Tag color={selectedEvent?.color ?? 'default'}>
                                        {selectedEvent?.label ?? selectedLog.eventType}
                                    </Tag>
                                ) : (
                                    '--'
                                ),
                            },
                            {
                                key: 'httpMethod',
                                label: '请求方法',
                                children: selectedLog.httpMethod?.toUpperCase() ?? '--',
                            },
                            {
                                key: 'target',
                                label: '目标',
                                span: 2,
                                children: selectedLog.target ?? '--',
                            },
                            {
                                key: 'device',
                                label: '设备',
                                children: selectedLog.deviceId
                                    ? renderDeviceIdentity(
                                          deviceMap,
                                          selectedLog.deviceId,
                                          selectedLog.deviceCode
                                      )
                                    : selectedLog.deviceCode || '--',
                            },
                            {
                                key: 'requestIp',
                                label: '请求 IP',
                                children: selectedLog.requestIp ?? '--',
                            },
                            {
                                key: 'message',
                                label: '摘要',
                                span: 2,
                                children: selectedLog.message ?? '--',
                            },
                        ]}
                    />
                    <div className="grid grid-cols-1 gap-4">
                        <JsonPayloadCard
                            title="请求体"
                            content={selectedRequest}
                            emptyText="当前记录没有请求体"
                        />
                        <JsonPayloadCard
                            title="响应体"
                            content={selectedResponse}
                            emptyText="当前记录没有响应体"
                        />
                    </div>
                </div>
            )}
        </Drawer>
    );
}
