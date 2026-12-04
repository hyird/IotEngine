interface VersionedRecord {
    id: unknown;
    revision?: string | number;
    packets?: Array<{ revision?: string | number }>;
}

function recordRevision(record: unknown): number {
    if (typeof record !== 'object' || record === null) return Number.NEGATIVE_INFINITY;
    const item = record as VersionedRecord;
    const top = Number(item.revision);
    let best = Number.isFinite(top) ? top : Number.NEGATIVE_INFINITY;
    if (Array.isArray(item.packets)) {
        for (const packet of item.packets) {
            const rev = Number(packet?.revision);
            if (Number.isFinite(rev) && rev > best) best = rev;
        }
    }
    return best;
}

export function retainNewerRecords(previous: unknown, incoming: unknown): unknown {
    if (previous === incoming) return previous;
    if (!Array.isArray(previous) || !Array.isArray(incoming)) return incoming;
    const known = new Map(previous.map((record) => [record?.id, record]));
    const result = incoming.map((record) => {
        const existing = known.get(record?.id);
        return existing && recordRevision(existing) > recordRevision(record) ? existing : record;
    });
    if (
        result.length === previous.length &&
        result.every((item, index) => item === previous[index])
    ) {
        return previous;
    }
    return result;
}
