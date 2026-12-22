import { CopyText } from '@/components/ui/copy_text';
import { Drawer } from '@/components/ui/dialog';
import { DetailsList } from '@/components/ui/panel';
import { StatusChip } from '@/components/ui/status';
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
        <div className="rounded-xl border border-separator bg-surface-secondary p-4">
            <div className="mb-3 text-sm font-medium text-foreground">{title}</div>
            {content ? (
                <CopyText
                    text={content}
                    label="复制内容"
                    className="!mb-0 max-h-[360px] overflow-auto whitespace-pre-wrap rounded-lg bg-console p-3 font-mono text-xs !text-inverse"
                >
                    {content}
                </CopyText>
            ) : (
                <div className="rounded-lg bg-surface px-3 py-6 text-center text-sm text-muted">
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
                    <DetailsList
                        bordered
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
                                    <div className="inline-flex flex-wrap items-center gap-2">
                                        <StatusChip
                                            color={
                                                selectedLog.status === 'success'
                                                    ? 'success'
                                                    : 'error'
                                            }
                                        >
                                            {selectedLog.status === 'success' ? '成功' : '失败'}
                                        </StatusChip>
                                        <span>
                                            {selectedLog.action === 'mqtt'
                                                ? 'MQTT / QoS 1'
                                                : `HTTP ${selectedLog.httpStatus ?? '--'}`}
                                        </span>
                                    </div>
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
                                    <StatusChip
                                        color={selectedLog.direction === 'pull' ? 'blue' : 'purple'}
                                    >
                                        {selectedLog.direction === 'pull' ? '主动调用' : '事件推送'}
                                    </StatusChip>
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
                                    <StatusChip color={selectedEvent?.color ?? 'default'}>
                                        {selectedEvent?.label ?? selectedLog.eventType}
                                    </StatusChip>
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
