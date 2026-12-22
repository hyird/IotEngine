import { keepPreviousData, useQuery } from '@tanstack/react-query';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import {
    createEdgeGroup,
    deleteEdgeGroup,
    getEdgeGroups,
    getEdgeInventory,
    renameEdge,
    setEdgeGroup,
    updateEdgeGroup,
} from '../edge_node.api';
import type { Edge } from '../edge_node.types';
import { edgeLiveQueryKeys, edgeQueryKeys } from '../edge_node.types';

/** Windows client installer download. */
export const windowsClientDownloadUrl = '/downloads/IotEngine-Setup-x64.exe';

const buildGroupTree = (items: Edge.GroupItem[]) => {
    const index = new Map<string, Edge.GroupTreeItem>();
    const roots: Edge.GroupTreeItem[] = [];
    for (const item of items) index.set(item.id, { ...item, children: [] });
    for (const item of index.values()) {
        const parent = item.parentId ? index.get(item.parentId) : undefined;
        if (parent) parent.children?.push(item);
        else roots.push(item);
    }
    return roots;
};
export const useEdgeInventory = (enabled = true) =>
    useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.inventory(),
        queryFn: () => getEdgeInventory(),
        enabled,
        placeholderData: keepPreviousData,
    });
export const useEdgeGroupTree = (enabled: boolean) =>
    useQuery({
        enabled,
        queryKey: edgeQueryKeys.groups(),
        queryFn: async ({ signal }) => buildGroupTree(await getEdgeGroups(signal)),
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
export function useRenameEdgeNode() {
    return useMutationWithMessage({
        mutationFn: (value: { id: string; data: Edge.NameDto }) => renameEdge(value.id, value.data),
        successMessage: '节点名称已更新',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
export function useAssignEdgeNodeGroup() {
    return useMutationWithMessage({
        mutationFn: (value: { id: string; data: Edge.GroupDto }) =>
            setEdgeGroup(value.id, value.data),
        successMessage: '节点分组已更新',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
export function useEdgeGroupSave() {
    return useSaveMutation<
        Edge.GroupSaveDto & {
            id?: string;
        },
        Edge.GroupSaveDto,
        Edge.GroupSaveDto
    >({
        createFn: createEdgeGroup,
        updateFn: updateEdgeGroup,
        toUpdatePayload: ({ id: _id, ...data }) => data,
        createMessage: '边缘节点分组已创建',
        updateMessage: '边缘节点分组已更新',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
export function useEdgeGroupDelete() {
    return useMutationWithMessage({
        mutationFn: deleteEdgeGroup,
        successMessage: '边缘节点分组已删除',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
