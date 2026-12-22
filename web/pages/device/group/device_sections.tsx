import { Button } from '@heroui/react/button';
import { Share2 } from 'lucide-react';
import type { CSSProperties, ReactNode } from 'react';
import { EmptyState, Skeleton } from '@/components/ui/feedback';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { Device, DeviceGroup } from '../device.types';
import type { DeviceStats, useDeviceGroups } from './use_device_groups';

const DEVICE_CARD_GRID_CLASS =
    'grid grid-cols-1 items-stretch gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';

const renderSectionStats = (sectionStats: DeviceStats) => (
    <div className="inline-flex flex-wrap items-center gap-1">
        <StatusChip color="blue" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
            {sectionStats.total} 个
        </StatusChip>
        {sectionStats.online > 0 && (
            <StatusChip color="green" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.online} 在线
            </StatusChip>
        )}
        {sectionStats.offline > 0 && (
            <StatusChip color="red" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.offline} 离线
            </StatusChip>
        )}
        {sectionStats.enabled > 0 && (
            <StatusChip color="purple" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.enabled} 已启用
            </StatusChip>
        )}
    </div>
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
                className="rounded-xl border border-separator bg-surface-secondary/60 px-3 py-2.5 [margin-left:var(--group-depth-offset)]"
                style={
                    {
                        '--group-depth-offset': depth > 0 ? `${Math.min(depth, 3) * 12}px` : '0px',
                    } as CSSProperties
                }
            >
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="text-[13px] font-semibold leading-5 text-foreground">
                        {group.name}
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-1">
                        {renderSectionStats(sectionStats)}
                        {group.can_share && (
                            <Tooltip title="分享整个设备分组">
                                <Button
                                    isIconOnly
                                    variant="ghost"
                                    size="sm"
                                    className="!h-6 !w-6 !p-0"
                                    onPress={() => openGroupShare(group)}
                                >
                                    <Share2 size="1em" />
                                </Button>
                            </Tooltip>
                        )}
                    </div>
                </div>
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
            <section className="rounded-xl border border-separator bg-surface-secondary/60 px-3 py-2.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="min-w-0 text-[13px] font-semibold leading-5 text-foreground">
                        未分组
                    </div>
                    {renderSectionStats(ungroupedStats)}
                </div>
                {renderDeviceCards(ungroupedDevices)}
            </section>
        );
    };
    if (isLoading && filteredDevices.length === 0)
        return (
            <div className={DEVICE_CARD_GRID_CLASS}>
                {['first', 'second', 'third', 'fourth'].map((key) => (
                    <div key={key} className="rounded-lg bg-surface px-3 py-2.5">
                        <Skeleton paragraph={{ rows: 3 }} />
                    </div>
                ))}
            </div>
        );
    if (filteredDevices.length === 0)
        return (
            <div className="py-12">
                <EmptyState
                    description={keyword ? '搜索无结果，请尝试调整关键词' : '暂无设备数据'}
                />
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
                        <EmptyState description="暂无未分组设备" />
                    </div>
                ))
            ) : (
                <section className="rounded-xl border border-separator bg-surface-secondary/60 px-3 py-2.5">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="text-[13px] font-semibold leading-5 text-foreground">
                            {selectedGroup?.name ?? '全部设备'}
                        </div>
                        {renderSectionStats(allStats)}
                    </div>
                    {renderDeviceCards(filteredDevices)}
                </section>
            )}
        </div>
    );
}
