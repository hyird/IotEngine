interface OrderedPoint {
    id: string;
    group?: string;
}

/** 先恢复 UUID 顺序，再按首次出现的组聚合，返回与卡片展示完全一致的展开顺序。 */
export function orderPoints<T extends OrderedPoint>(
    points: readonly T[],
    order?: readonly string[]
): T[] {
    const remaining = new Map(points.map((point) => [point.id, point]));
    const ordered: T[] = [];
    for (const id of order ?? []) {
        const point = remaining.get(id);
        if (!point) continue;
        ordered.push(point);
        remaining.delete(id);
    }
    ordered.push(...remaining.values());
    const groups = new Map<string, T[]>();
    for (const point of ordered) {
        const group = point.group?.trim() ?? '';
        const members = groups.get(group);
        if (members) members.push(point);
        else groups.set(group, [point]);
    }
    return [...groups.values()].flat();
}
