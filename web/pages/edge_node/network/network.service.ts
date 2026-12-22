import { useQuery } from '@tanstack/react-query';
import { useCallback } from 'react';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { configureNetwork, getPlmnNames } from '../edge_node.api';
import type { Edge } from '../edge_node.types';
import { edgeQueryKeys, plmnNamesQueryKey } from '../edge_node.types';

/** Resolves a reported PLMN code (MCC+MNC) to its operator name; other values pass through. */
export function mobileOperatorName(value: string, names: Readonly<Record<string, string>>) {
    const operator = value.trim();
    if (!/^\d{5,6}$/.test(operator)) return operator;
    return (
        names[operator] ??
        (operator.length === 6 ? names[operator.slice(0, 5)] : undefined) ??
        operator
    );
}

const EMPTY_PLMN_NAMES: Readonly<Record<string, string>> = {};

/** Operator name resolver; codes show unchanged until the static PLMN table has loaded. */
export function useMobileOperatorName() {
    const { data: names = EMPTY_PLMN_NAMES } = useQuery({
        queryKey: plmnNamesQueryKey,
        queryFn: ({ signal }) => getPlmnNames(signal),
        staleTime: Infinity,
        gcTime: Infinity,
    });
    return useCallback((value: string) => mobileOperatorName(value, names), [names]);
}
export function useConfigureEdgeNetwork() {
    return useMutationWithMessage({
        mutationFn: (value: { id: string; data: Edge.NetworkDto }) =>
            configureNetwork(value.id, value.data),
        successMessage: '网络配置已下发',
        invalidateKeys: [edgeQueryKeys.all],
    });
}
