import { useEffect, useRef, useState } from 'react';
import type { Edge } from '../edge_node.types';
import { useLogSnapshot, useSetEdgeLogLevel } from './logs.service';

export function useEdgeLogs(node: Edge.Node, active: boolean) {
    const [filter, setFilter] = useState<Edge.LogLevel>();
    const [pending, setPending] = useState<{
        previous?: Edge.LogSetting;
        target: Edge.LogSetting;
    }>();
    const control = useSetEdgeLogLevel();
    const enabled = active && node.status.online && node.capability.logs;
    const snapshot = useLogSnapshot(node.id, { limit: 48, level: filter }, enabled);
    const reported = node.status.log?.level;
    // Keep the optimistic value through unrelated snapshots until this node reports a change.
    useEffect(() => {
        if (pending && pending.previous !== reported) setPending(undefined);
    }, [pending, reported]);
    const refresh = useRef(snapshot.refresh);
    useEffect(() => {
        refresh.current = snapshot.refresh;
    }, [snapshot.refresh]);
    function selectLevel(level: Edge.LogSetting) {
        setPending({ previous: reported, target: level });
        control.mutate(
            { id: node.id, data: { level } },
            {
                onSuccess: () => void refresh.current(),
                onError: () => setPending(undefined),
            }
        );
    }
    return {
        ...snapshot,
        filter,
        setFilter,
        level: pending?.target ?? reported,
        selectLevel,
        saving: control.isPending,
    };
}
