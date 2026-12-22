import { Popover } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { Access } from '../open_access.types';

export function deviceSearchText(
    deviceMap: ReadonlyMap<string, Access.DeviceOption>,
    deviceId: string
) {
    const device = deviceMap.get(deviceId);
    return device ? `${device.name} ${device.deviceCode} ${device.id}` : deviceId;
}

export function renderDeviceIdentity(
    deviceMap: ReadonlyMap<string, Access.DeviceOption>,
    deviceId: string,
    fallbackCode?: string | null
) {
    const device = deviceMap.get(deviceId);
    const name = device?.name || deviceId;
    const code = device?.deviceCode || fallbackCode;
    return (
        <span className="inline-flex min-w-0 flex-col leading-4">
            <span className="truncate">{name}</span>
            {code && <span className="font-mono text-[11px] text-muted">{code}</span>}
        </span>
    );
}

export function renderDeviceScope(
    deviceMap: ReadonlyMap<string, Access.DeviceOption>,
    deviceIds: string[]
) {
    if (deviceIds.length === 0) return '--';
    const visible = deviceIds.slice(0, 2);
    const hiddenCount = deviceIds.length - visible.length;
    return (
        <div className="max-w-[300px]">
            <div className="mb-1 text-xs text-muted">{deviceIds.length} 台设备</div>
            <div className="inline-flex flex-wrap items-center gap-1">
                {visible.map((deviceId) => (
                    <StatusChip key={deviceId} className="!py-1">
                        {renderDeviceIdentity(deviceMap, deviceId)}
                    </StatusChip>
                ))}
                {hiddenCount > 0 && (
                    <Popover
                        trigger="hover"
                        title="设备明细"
                        content={
                            <div className="max-w-[360px]">
                                <div className="inline-flex flex-wrap items-center gap-1">
                                    {deviceIds.map((deviceId) => (
                                        <StatusChip key={deviceId} className="!py-1">
                                            {renderDeviceIdentity(deviceMap, deviceId)}
                                        </StatusChip>
                                    ))}
                                </div>
                            </div>
                        }
                    >
                        <StatusChip color="processing">+{hiddenCount}</StatusChip>
                    </Popover>
                )}
            </div>
        </div>
    );
}
