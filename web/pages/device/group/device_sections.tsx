import { ShareAltOutlined } from '@ant-design/icons';
import { Button, Empty, Flex, Skeleton, Space, Tag, Tooltip } from 'antd';
import type { CSSProperties, ReactNode } from 'react';
import type { Device, DeviceGroup } from '../device.types';
import type { DeviceStats, useDeviceGroups } from './use_device_groups';

const DEVICE_CARD_GRID_CLASS =
    'grid grid-cols-1 items-stretch gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';

const renderSectionStats = (sectionStats: DeviceStats) => (
    <Space size={4} wrap>
        <Tag color="blue" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
            {sectionStats.total} 个
        </Tag>
        {sectionStats.online > 0 && (
            <Tag color="green" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.online} 在线
            </Tag>
        )}
        {sectionStats.offline > 0 && (
            <Tag color="red" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.offline} 离线
            </Tag>
        )}
        {sectionStats.enabled > 0 && (
            <Tag color="purple" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.enabled} 已启用
            </Tag>
        )}
    </Space>
);

interface DeviceSectionsProps {
    groups: ReturnType<typeof useDeviceGroups>;
    selectedGroupId: string | null;
    keyword: string;
    isLoading: boolean;
    openGroupShare: (group: DeviceGroup.TreeItem) => void;
    renderDeviceCards: (devices: Device.Overview[]) => ReactNode;
}

export function DeviceSections({
    groups,
    selectedGroupId,
    keyword,
    isLoading,
    openGroupShare,
    renderDeviceCards,
}: DeviceSectionsProps) {
    const {
        selectedGroup,
        groupRoots,
        filteredDevices,
        visibleDeviceMap,
        groupStats,
        ungroupedDevices,
        ungroupedStats,
        allStats,
    } = groups;
    const renderGroupSection = (group: DeviceGroup.TreeItem, depth = 0): ReactNode => {
        const sectionStats = groupStats.get(group.id);
        if (!sectionStats?.total) return null;
        const directDevices = visibleDeviceMap.get(group.id) ?? [];
        const visibleChildren = (group.children ?? []).filter(
            (child) => (groupStats.get(child.id)?.total ?? 0) > 0
        );
        return (
            <section
                key={group.id}
                className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5 [margin-left:var(--group-depth-offset)]"
                style={
                    {
                        '--group-depth-offset': depth > 0 ? `${Math.min(depth, 3) * 12}px` : '0px',
                    } as CSSProperties
                }
            >
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="text-[13px] font-semibold leading-5 text-slate-800">
                        {group.name}
                    </div>
                    <Space size={4} wrap>
                        {renderSectionStats(sectionStats)}
                        {group.can_share && (
                            <Tooltip title="分享整个设备分组">
                                <Button
                                    type="text"
                                    size="small"
                                    className="!h-6 !w-6 !p-0"
                                    icon={<ShareAltOutlined />}
                                    onClick={() => openGroupShare(group)}
                                />
                            </Tooltip>
                        )}
                    </Space>
                </Flex>
                {directDevices.length > 0 && renderDeviceCards(directDevices)}
                {visibleChildren.length > 0 && (
                    <div className="mt-2.5 flex flex-col gap-2.5">
                        {visibleChildren.map((child) => renderGroupSection(child, depth + 1))}
                    </div>
                )}
            </section>
        );
    };
    const renderUngroupedSection = () => {
        if (!ungroupedDevices.length) return null;
        return (
            <section className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5">
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="min-w-0 text-[13px] font-semibold leading-5 text-slate-800">
                        未分组
                    </div>
                    {renderSectionStats(ungroupedStats)}
                </Flex>
                {renderDeviceCards(ungroupedDevices)}
            </section>
        );
    };
    if (isLoading && filteredDevices.length === 0)
        return (
            <div className={DEVICE_CARD_GRID_CLASS}>
                {['first', 'second', 'third', 'fourth'].map((key) => (
                    <div key={key} className="rounded-lg bg-white px-3 py-2.5">
                        <Skeleton active title paragraph={{ rows: 3 }} />
                    </div>
                ))}
            </div>
        );
    if (filteredDevices.length === 0)
        return (
            <div className="py-12">
                <Empty description={keyword ? '搜索无结果，请尝试调整关键词' : '暂无设备数据'} />
            </div>
        );
    return (
        <div className="flex w-full flex-col gap-2.5">
            {groupRoots.length > 0 ? (
                <>
                    {groupRoots.map((group) => renderGroupSection(group))}
                    {selectedGroupId === null && renderUngroupedSection()}
                </>
            ) : selectedGroupId === 'ungrouped' ? (
                (renderUngroupedSection() ?? (
                    <div className="py-12">
                        <Empty description="暂无未分组设备" />
                    </div>
                ))
            ) : (
                <section className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5">
                    <Flex justify="space-between" align="center" gap={8} wrap>
                        <div className="text-[13px] font-semibold leading-5 text-slate-800">
                            {selectedGroup?.name ?? '全部设备'}
                        </div>
                        {renderSectionStats(allStats)}
                    </Flex>
                    {renderDeviceCards(filteredDevices)}
                </section>
            )}
        </div>
    );
}
