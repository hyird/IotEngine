import { useMutationWithMessage } from '@/hooks/use_mutation';
import { useSnapshotQuery } from '@/hooks/use_snapshot_query';
import * as api from '../device.api';
import { deviceKeys } from '../device.service';
import type { Device } from '../device.types';
import { matchesDeviceCommandBatch } from './command_result';

export function useDeviceCommand() {
    return useMutationWithMessage({
        mutationFn: ({ deviceId, data }: { deviceId: string; data: Device.Command }) =>
            api.createDeviceCommand(deviceId, data),
        errorMessage: (error) => error.message,
    });
}

export function useDeviceCommandResults(commandIds: string[], enabled: boolean) {
    return useSnapshotQuery({
        queryKey: [...deviceKeys.all, 'command-results', commandIds],
        streamKey: commandIds,
        queryFn: () => {
            const stream = api.getDeviceCommandStatuses(commandIds);
            return stream.filter((result) => matchesDeviceCommandBatch(commandIds, result));
        },
        enabled: enabled && commandIds.length > 0,
    });
}
