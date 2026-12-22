import { App } from 'antd';
import { useEffect, useMemo, useRef, useState } from 'react';
import { useAuthStore } from '@/store/auth_store';
import type { Edge } from '../edge_node.types';
import { persistEdgeNodeOrder, sortEdgeNodes } from '../inventory/order.service';

/** Only compare nodes present in both the optimistic order and the latest inventory. */
function orderConfirmed(nodes: Edge.Node[], ids: string[]) {
    const ranks = new Map(ids.map((id, index) => [id, index]));
    let previous = -1;
    for (const node of nodes) {
        const rank = ranks.get(node.id);
        if (rank === undefined) continue;
        if (rank < previous) return false;
        previous = rank;
    }
    return true;
}

export function useEdgeNodeOrder(nodes: Edge.Node[], canReorder: boolean) {
    const { message } = App.useApp();
    const owner = useAuthStore((state) => state.user?.id);
    const [preview, setPreview] = useState<{ owner?: string; ids: string[] }>();
    const [pending, setPending] = useState(false);
    const orderLock = useRef(false);
    const serverNodes = useMemo(() => sortEdgeNodes(nodes), [nodes]);
    const orderedNodes = useMemo(
        () =>
            preview && preview.owner === owner
                ? sortEdgeNodes(serverNodes, preview.ids)
                : serverNodes,
        [serverNodes, preview, owner]
    );
    useEffect(() => {
        if (!preview || pending) return;
        if (preview.owner !== owner || orderConfirmed(serverNodes, preview.ids))
            setPreview(undefined);
    }, [preview, owner, pending, serverNodes]);

    async function reorder(items: Edge.Node[], ids: string[]) {
        if (!canReorder || orderLock.current) return false;
        const sectionIds = new Set(items.map((node) => node.id));
        if (ids.length !== items.length || ids.some((id) => !sectionIds.has(id))) return false;
        orderLock.current = true;
        setPending(true);
        try {
            await persistEdgeNodeOrder(
                orderedNodes.map((node) => node.id),
                ids,
                (next) => {
                    if (useAuthStore.getState().user?.id === owner)
                        setPreview({ owner, ids: next });
                }
            );
            if (useAuthStore.getState().user?.id === owner) message.success('节点顺序已保存');
            return true;
        } catch (error) {
            if (useAuthStore.getState().user?.id === owner) {
                setPreview(preview);
                message.error(
                    `排序保存失败，已恢复原顺序：${error instanceof Error ? error.message : String(error)}`
                );
            }
            return false;
        } finally {
            orderLock.current = false;
            setPending(false);
        }
    }

    return { orderedNodes, reorder, disabled: !canReorder || pending };
}
