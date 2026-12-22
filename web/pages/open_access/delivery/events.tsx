import { StatusChip } from '@/components/ui/status';
import type { Access } from '../open_access.types';

export const EVENT_TYPE_OPTIONS: Array<{
    label: string;
    value: Access.EventType;
    color: string;
}> = [
    { label: '数据上报', value: 'device.data.reported', color: 'blue' },
    { label: '图片上报', value: 'device.image.reported', color: 'cyan' },
    { label: '命令已接受', value: 'device.command.accepted', color: 'orange' },
    { label: '命令状态更新', value: 'device.command.updated', color: 'geekblue' },
    { label: '告警触发', value: 'device.alert.triggered', color: 'red' },
    { label: '告警恢复', value: 'device.alert.resolved', color: 'green' },
];

export function eventMeta(eventType?: string | null) {
    return EVENT_TYPE_OPTIONS.find((item) => item.value === eventType);
}

export function renderEventTypes(eventTypes: Access.EventType[]) {
    return (
        <div className="inline-flex flex-wrap items-center gap-1">
            {eventTypes.map((eventType) => {
                const meta = eventMeta(eventType);
                return (
                    <StatusChip key={eventType} color={meta?.color ?? 'default'}>
                        {meta?.label ?? eventType}
                    </StatusChip>
                );
            })}
        </div>
    );
}
