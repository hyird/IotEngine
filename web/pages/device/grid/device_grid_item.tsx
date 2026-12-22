import { Flex, Tag, Tooltip } from 'antd';
import type { CSSProperties, ReactNode } from 'react';
import { memo, useMemo } from 'react';
import DeviceCard from '@/components/device_card';
import type { Link } from '../../link/link.types';
import { DeviceCardActions, type DeviceCardActionsProps } from './device_card_actions';
import { buildCardItems, getDeviceSpan } from './device_card_items';
import { DeviceConnection } from './device_connection';

export interface DeviceGridItemProps extends DeviceCardActionsProps {
    /** 当前行内实际占用的列数，由网格计算。 */
    span: number;
    dragHandle?: ReactNode;
    linkById: ReadonlyMap<string, Link.Item>;
}

export const DeviceGridItem = memo(
    ({ span, dragHandle, linkById, ...actions }: DeviceGridItemProps) => {
        const { device, online } = actions;
        const items = useMemo(() => buildCardItems(device), [device]);
        const wide = getDeviceSpan(device) > 1;
        const spanStyle = useMemo<CSSProperties | undefined>(
            () => (span > 1 ? { gridColumn: `span ${span}` } : undefined),
            [span]
        );
        return (
            <div className="flex h-full min-w-0 flex-col" style={spanStyle}>
                <DeviceCard
                    title={
                        <Flex
                            justify="space-between"
                            align="start"
                            gap={6}
                            className="w-full min-w-0"
                        >
                            <div className="min-w-0 flex-1 text-left">
                                <Tooltip title={device.name}>
                                    <div className="truncate whitespace-nowrap text-[13px] font-semibold leading-4 text-slate-900">
                                        {device.name}
                                    </div>
                                </Tooltip>
                                <Tooltip
                                    title={`编码：${device.device_code} · 设备 ID：${device.id}`}
                                >
                                    <div className="mt-0.5 truncate text-[11px] font-normal leading-3.5 text-slate-400">
                                        编码：{device.device_code}
                                    </div>
                                </Tooltip>
                            </div>
                            <Flex align="center" gap={2} className="shrink-0">
                                <Tag
                                    color={online ? 'success' : 'error'}
                                    className="!mr-0 shrink-0 !rounded !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                >
                                    {online ? '在线' : '离线'}
                                </Tag>
                                {dragHandle}
                            </Flex>
                        </Flex>
                    }
                    subtitle={
                        <DeviceConnection device={device} link={linkById.get(device.link_id)} />
                    }
                    items={items}
                    column={wide ? 8 : 4}
                    extra={<DeviceCardActions {...actions} />}
                />
            </div>
        );
    }
);
