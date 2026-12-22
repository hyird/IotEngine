import { Popover, Space, Tag } from 'antd';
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
            {code && <span className="font-mono text-[11px] text-slate-400">{code}</span>}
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
            <div className="mb-1 text-xs text-slate-500">{deviceIds.length} 台设备</div>
            <Space size={[4, 4]} wrap>
                {visible.map((deviceId) => (
                    <Tag key={deviceId} className="!py-1">
                        {renderDeviceIdentity(deviceMap, deviceId)}
                    </Tag>
                ))}
                {hiddenCount > 0 && (
                    <Popover
                        trigger="hover"
                        title="设备明细"
                        content={
                            <div className="max-w-[360px]">
                                <Space size={[4, 4]} wrap>
                                    {deviceIds.map((deviceId) => (
                                        <Tag key={deviceId} className="!py-1">
                                            {renderDeviceIdentity(deviceMap, deviceId)}
                                        </Tag>
                                    ))}
                                </Space>
                            </div>
                        }
                    >
                        <Tag color="processing">+{hiddenCount}</Tag>
                    </Popover>
                )}
            </Space>
        </div>
    );
}
