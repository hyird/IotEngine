import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import { retainNewerRecords } from '@/utils/versioned_records';
import { getDebugPackets, setDebug } from '../link.api';
import { linkQueryKeys } from '../link.service';

export function useLinkDebug(id: string, open: boolean) {
    const packets = useSnapshotQuery({
        queryKey: linkQueryKeys.debug(id),
        streamKey: id,
        queryFn: () => getDebugPackets(id),
        structuralSharing: retainNewerRecords,
        enabled: open,
    });
    const toggle = useMutationWithMessage({
        mutationFn: (enabled: boolean) => setDebug(id, enabled),
        successMessage: '调试设置已保存',
    });
    return { packets, toggle };
}
