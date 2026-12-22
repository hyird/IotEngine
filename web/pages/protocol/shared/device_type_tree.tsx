import type { ReactNode } from 'react';
import { EmptyState, Skeleton } from '@/components/ui/feedback';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { Tree } from '@/components/ui/tree';

import type { ProtocolConfigItem, ProtocolType } from '../protocol.types';

interface DeviceTypeTreeProps<P extends ProtocolType> {
    items: readonly ProtocolConfigItem<P>[];
    loading: boolean;
    selectedId?: string;
    onSelect: (id: string) => void;
    /** 名称右侧的概要标签内容，如点位数量。 */
    summary: (item: ProtocolConfigItem<P>) => ReactNode;
}

/** 协议设备类型侧栏列表：名称、概要、启用状态，悬停显示备注。 */
export function DeviceTypeTree<P extends ProtocolType>({
    items,
    loading,
    selectedId,
    onSelect,
    summary,
}: DeviceTypeTreeProps<P>) {
    if (loading) return <Skeleton paragraph={{ rows: 6 }} />;
    if (items.length === 0) return <EmptyState description="暂无设备类型" />;
    return (
        <Tree
            aria-label="设备类型"
            selectedKeys={selectedId ? [selectedId] : []}
            onSelect={(keys) => {
                if (keys.length > 0) onSelect(String(keys[0]));
            }}
            treeData={items.map((item) => ({
                key: item.id,
                textValue: item.name,
                title: (
                    <Tooltip title={item.remark || '暂无备注'} placement="right">
                        <div className="flex items-center justify-between gap-1 h-8 min-w-0 p-1">
                            <span className="min-w-0 truncate">{item.name}</span>
                            <div className="inline-flex items-center gap-1 shrink-0">
                                <StatusChip color="blue" className="!me-0">
                                    {summary(item)}
                                </StatusChip>
                                <StatusChip
                                    color={item.enabled ? 'green' : 'red'}
                                    className="!me-0"
                                >
                                    {item.enabled ? '启用' : '禁用'}
                                </StatusChip>
                            </div>
                        </div>
                    </Tooltip>
                ),
            }))}
        />
    );
}
