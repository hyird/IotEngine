import { ShareAltOutlined } from '@ant-design/icons';
import { useCallback } from 'react';
import type { GroupFormValues } from '@/components/group_form_modal';
import { type GroupTreeAction, GroupTreePanel } from '@/components/group_tree_panel';
import { useDeviceGroupDelete, useDeviceGroupSave } from '../device.service';
import type { DeviceGroup } from '../device.types';

const deviceGroupTitle = (group: DeviceGroup.TreeItem) =>
    `${group.name} (${group.deviceCount ?? 0})`;

const deviceGroupFormValues = (group: DeviceGroup.TreeItem): GroupFormValues => ({
    id: group.id,
    name: group.name,
    parentId: group.parent_id || undefined,
    sortOrder: group.sort_order,
    status: group.status,
    remark: group.remark,
});

export interface DeviceGroupPanelProps {
    groups: DeviceGroup.TreeItem[];
    loading: boolean;
    selectedGroupId: string | null;
    onSelect: (groupId: string | null) => void;
    canManageGroup: boolean;
    ungroupedCount: number;
    onShare: (group: DeviceGroup.TreeItem) => void;
}

export const DeviceGroupPanel = ({
    groups,
    loading,
    selectedGroupId,
    onSelect,
    canManageGroup,
    ungroupedCount,
    onShare,
}: DeviceGroupPanelProps) => {
    const saveMutation = useDeviceGroupSave();
    const deleteMutation = useDeviceGroupDelete();
    const shareActions = useCallback(
        (group: DeviceGroup.TreeItem): GroupTreeAction[] =>
            group.can_share
                ? [
                      {
                          key: 'share',
                          label: '分享分组',
                          icon: <ShareAltOutlined />,
                          onClick: () => onShare(group),
                      },
                  ]
                : [],
        [onShare]
    );
    return (
        <GroupTreePanel
            groups={groups}
            loading={loading}
            selectedGroupId={selectedGroupId}
            onSelect={onSelect}
            allLabel="全部设备"
            ungroupedCount={ungroupedCount}
            groupTitle={deviceGroupTitle}
            canManage={canManageGroup}
            formNoun="分组"
            deleteHint="删除后该分组下的子分组和设备不会被删除，但需要先移除或转移。"
            saving={saveMutation.isPending}
            toFormValues={deviceGroupFormValues}
            onSave={({ parentId, sortOrder, ...values }, onSaved) =>
                saveMutation.mutate(
                    // 后端以空字符串表示顶级分组；parent_id 不接受 null。
                    { ...values, parent_id: parentId ?? '', sort_order: sortOrder },
                    { onSuccess: onSaved }
                )
            }
            onDelete={(group) => deleteMutation.mutate(group.id)}
            extraActions={shareActions}
        />
    );
};
