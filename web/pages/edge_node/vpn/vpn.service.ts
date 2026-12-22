import { useQuery } from '@tanstack/react-query';
import { useCallback, useMemo } from 'react';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import {
    createEdgeVpnPeer,
    getEdgeVpnState,
    getVpnNetworks,
    revokeEdgeVpnPeer,
    syncEdgeVpnPeer,
    updateEdgeVpnRoute,
} from '../edge_node.api';
import type { EdgeVpn } from '../edge_node.types';
import { edgeLiveQueryKeys, edgeQueryKeys } from '../edge_node.types';

export const useEdgeVpn = (nodeId: string | undefined, enabled: boolean) => {
    const networks = useQuery({
        queryKey: edgeQueryKeys.vpnNetworks(),
        queryFn: ({ signal }) => getVpnNetworks(signal),
        enabled,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
    const state = useSnapshotQuery({
        queryKey: edgeLiveQueryKeys.vpn(nodeId),
        streamKey: nodeId ?? null,
        queryFn: () => getEdgeVpnState(nodeId ?? ''),
        enabled: enabled && Boolean(nodeId),
    });
    const networkList = networks.data?.list;
    const data = useMemo(
        () => (state.data && networkList ? { ...state.data, networks: networkList } : undefined),
        [state.data, networkList]
    );
    const refetchState = state.refetch;
    const refetchNetworks = networks.refetch;
    const refetch = useCallback(
        () => Promise.all([refetchState(), refetchNetworks()]),
        [refetchState, refetchNetworks]
    );
    return {
        data,
        error: state.error ?? networks.error,
        connectionError: state.connectionError,
        isLoading: state.isLoading || networks.isLoading,
        isFetching: state.isFetching || networks.isFetching,
        refetch,
    };
};
const vpnInvalidations = [edgeQueryKeys.all];
export const useEdgeVpnPeerCreate = () =>
    useMutationWithMessage({
        mutationFn: createEdgeVpnPeer,
        successMessage: '节点 VPN 已启用，正在下发桥接网段映射',
        invalidateKeys: vpnInvalidations,
    });
export const useEdgeVpnPeerSync = () =>
    useMutationWithMessage({
        mutationFn: syncEdgeVpnPeer,
        successMessage: 'VPN 配置已重新下发',
        invalidateKeys: vpnInvalidations,
    });
export const useEdgeVpnPeerRevoke = () =>
    useMutationWithMessage({
        mutationFn: revokeEdgeVpnPeer,
        successMessage: 'VPN Peer 已撤销',
        invalidateKeys: vpnInvalidations,
    });
export const useEdgeVpnRouteUpdate = () =>
    useMutationWithMessage({
        mutationFn: ({ id, data }: { id: string; data: Partial<EdgeVpn.RouteDto> }) =>
            updateEdgeVpnRoute(id, data),
        successMessage: '虚拟网段已更新，正在下发配置',
        invalidateKeys: vpnInvalidations,
    });
