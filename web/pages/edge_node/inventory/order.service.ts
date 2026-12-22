import { reorderEdgeNodes } from '../edge_node.api';
import type { Edge } from '../edge_node.types';

/** Replace only participating slots; unrelated groups keep their exact positions. */
export function replaceEdgeNodeOrder(current: readonly string[], ordered: readonly string[]) {
    const participants = new Set(ordered);
    const present = new Set(current);
    if (participants.size !== ordered.length || ordered.some((id) => !present.has(id)))
        throw new Error('节点列表已变化，请刷新后重试');
    let index = 0;
    return current.map((id) => (participants.has(id) ? ordered[index++] : id));
}

export function sortEdgeNodes(nodes: readonly Edge.Node[], order: readonly string[] = []) {
    const ranks = new Map(order.map((id, index) => [id, index]));
    return [...nodes].sort((a, b) => {
        const left = ranks.get(a.id);
        const right = ranks.get(b.id);
        if (left !== undefined || right !== undefined)
            return (left ?? Number.MAX_SAFE_INTEGER) - (right ?? Number.MAX_SAFE_INTEGER);
        return (
            (a.sortOrder ?? 0) - (b.sortOrder ?? 0) ||
            b.createdAt.localeCompare(a.createdAt) ||
            a.id.localeCompare(b.id)
        );
    });
}

/** A rejected save returns to the prior order, never committing a local-only success. */
export async function persistEdgeNodeOrder(
    current: readonly string[],
    ordered: readonly string[],
    preview: (ids: string[]) => void
) {
    const previous = [...current];
    const next = replaceEdgeNodeOrder(current, ordered);
    preview(next);
    try {
        await reorderEdgeNodes([...ordered]);
        return next;
    } catch (error) {
        preview(previous);
        throw error;
    }
}
