import { useQuery } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import * as api from '../device.api';
import { deviceQueryKeys } from '../device.service';
import type { Device } from '../device.types';

const shareKeys = {
    all: ['device-shares'] as const,
    list: (kind: 'device' | 'group', id: string) => ['device-shares', kind, id, 'list'] as const,
    targets: (kind: 'device' | 'group', id: string) =>
        ['device-shares', kind, id, 'targets'] as const,
};

type SharedResource = { kind: 'device' | 'group'; id: string; name: string };
const EMPTY_TARGETS: Device.ShareTarget[] = [];

function useReplaceShares(kind: SharedResource['kind']) {
    const replace = kind === 'group' ? api.replaceDeviceGroupShares : api.replaceDeviceShares;
    return useMutationWithMessage({
        mutationFn: ({ id, shares }: { id: string; shares: Device.ReplaceSharesDto['shares'] }) =>
            replace(id, { shares }),
        successMessage: kind === 'group' ? '设备分组分享已更新' : '设备分享已更新',
        invalidateKeys: [shareKeys.all, deviceQueryKeys.all],
    });
}

export function useDeviceSharing(resource: SharedResource | null) {
    const id = resource?.id ?? '';
    const kind = resource?.kind ?? 'device';
    const getShares = kind === 'group' ? api.getDeviceGroupShares : api.getDeviceShares;
    const getTargets =
        kind === 'group' ? api.getDeviceGroupShareTargets : api.getDeviceShareTargets;
    const shares = useQuery({
        queryKey: shareKeys.list(kind, id),
        queryFn: ({ signal }) => getShares(id, signal),
        enabled: !!id,
        refetchOnWindowFocus: false,
    });
    const targets = useQuery({
        queryKey: shareKeys.targets(kind, id),
        queryFn: ({ signal }) => getTargets(id, signal),
        enabled: !!id,
        refetchOnWindowFocus: false,
    });
    const deviceWrite = useReplaceShares('device');
    const groupWrite = useReplaceShares('group');
    const replace = (nextShares: Device.ReplaceSharesDto['shares'], onSuccess?: () => void) => {
        if (!resource) return;
        const write = kind === 'group' ? groupWrite : deviceWrite;
        write.mutate({ id, shares: nextShares }, { onSuccess });
    };
    return {
        shares: shares.data ?? [],
        targets: targets.data ?? EMPTY_TARGETS,
        sharesLoading: shares.isLoading,
        targetsLoading: targets.isLoading,
        replacing: deviceWrite.isPending || groupWrite.isPending,
        replace,
    };
}
