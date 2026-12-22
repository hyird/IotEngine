import { replaceEqualDeep } from '@tanstack/react-query';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useLinkOptions } from '../../link/link.service';
import type { Link } from '../../link/link.types';
import type { Device } from '../device.types';
import { mergeDeviceRealtimeSnapshot, sortDevices } from './device_projection';
import { useDeviceList, useDeviceRealtimeSnapshot, useDeviceReorder } from './grid.service';

const EMPTY_DEVICE_LIST: Device.Overview[] = [];
const EMPTY_LINK_OPTIONS: Link.Item[] = [];
const DEVICE_ORDER_STORAGE_KEY = 'iot:device-card-order:v1';

export function useDeviceOverview(canQuery: boolean, canEdit: boolean) {
    const {
        data,
        isLoading,
        error: listError,
        connectionError: listConnectionError,
        isFetching: isListFetching,
        refetch,
    } = useDeviceList({
        enabled: canQuery,
        // Device metadata is stable between edits. Realtime snapshots below keep the page fresh
        // without repeatedly rebuilding and transferring the complete device list.
    });
    const {
        data: realtimeSnapshotData,
        error: realtimeError,
        connectionError: realtimeConnectionError,
        isFetching: isRealtimeSnapshotFetching,
        refetch: refetchRealtimeSnapshot,
    } = useDeviceRealtimeSnapshot({
        enabled: canQuery && !!data,
    });
    const { data: linkOptions = EMPTY_LINK_OPTIONS, refetch: refetchLinks } = useLinkOptions({
        enabled: canQuery,
    });
    const { mutate: reorder } = useDeviceReorder();
    const [localDeviceOrder, setLocalDeviceOrder] = useState<string[]>(() => {
        try {
            const stored = window.localStorage.getItem(DEVICE_ORDER_STORAGE_KEY);
            const parsed = stored ? JSON.parse(stored) : null;
            return Array.isArray(parsed)
                ? parsed.filter((item): item is string => typeof item === 'string')
                : [];
        } catch {
            return [];
        }
    });
    const committedDevices = useRef<Device.Overview[]>([]);
    const deviceList = useMemo(() => {
        const realtimeSnapshotById = new Map<string, Device.RealtimeSnapshot>();
        for (const snapshot of realtimeSnapshotData?.list ?? [])
            realtimeSnapshotById.set(snapshot.id, snapshot);
        const merged = (data?.list ?? EMPTY_DEVICE_LIST).map((device) =>
            mergeDeviceRealtimeSnapshot(device, realtimeSnapshotById.get(device.id))
        );
        const ordered = sortDevices(merged, localDeviceOrder);
        // Keep unchanged card props stable when another device reports a value.
        return replaceEqualDeep(committedDevices.current, ordered);
    }, [data, localDeviceOrder, realtimeSnapshotData]);
    useLayoutEffect(() => {
        committedDevices.current = deviceList;
    }, [deviceList]);
    const isFetching = isListFetching || isRealtimeSnapshotFetching;
    const linkById = useMemo(
        () => new Map(linkOptions.map((link) => [link.id, link])),
        [linkOptions]
    );
    useEffect(() => {
        const hasStaleConnectedLink = deviceList.some((device) => {
            if (device.edge_node_id || !device.link_id || !device.connected) return false;
            const link = linkById.get(device.link_id);
            if (!link) return false;
            const state = device.target_id
                ? link.endpoint.targets.find((item) => item.id === device.target_id)?.runtime?.state
                : link.runtime?.state;
            return state !== 'connected' && state !== 'listening';
        });
        if (hasStaleConnectedLink) void refetchLinks();
    }, [deviceList, linkById, refetchLinks]);
    const handleReorderDevices = useCallback(
        (sectionDevices: readonly Device.Overview[], orderedIds: string[]) => {
            const sectionSet = new Set(sectionDevices.map((device) => device.id));
            setLocalDeviceOrder((previous) => {
                const currentIds = deviceList.map((device) => device.id);
                let base = currentIds;
                if (previous.length) {
                    const currentSet = new Set(currentIds);
                    const previousSet = new Set(previous);
                    base = previous.filter((id) => currentSet.has(id));
                    for (const id of currentIds) if (!previousSet.has(id)) base.push(id);
                }
                let replacementIndex = 0;
                const next = base.map((id) =>
                    sectionSet.has(id) ? (orderedIds[replacementIndex++] ?? id) : id
                );
                try {
                    window.localStorage.setItem(DEVICE_ORDER_STORAGE_KEY, JSON.stringify(next));
                } catch {
                    // Ignore localStorage quota errors.
                }
                return next;
            });
            if (canEdit && sectionDevices.every((device) => device.can_edit !== false)) {
                reorder({ device_ids: orderedIds });
            }
        },
        [deviceList, canEdit, reorder]
    );
    const reload = () => void Promise.all([refetch(), refetchRealtimeSnapshot()]);
    return {
        deviceList,
        linkOptions,
        linkById,
        handleReorderDevices,
        isLoading,
        isFetching,
        reload,
        error: listError ?? realtimeError,
        connectionError: listConnectionError ?? realtimeConnectionError,
        retry: listConnectionError
            ? refetch
            : realtimeConnectionError
              ? refetchRealtimeSnapshot
              : undefined,
    };
}
