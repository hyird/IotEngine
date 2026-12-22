import { useQuery } from '@tanstack/react-query';
import * as api from '../protocol.api';
import type { ExternalIoHardwareModel, ExternalIoPoint } from './external_io.types';

export function externalIoAvailableChannels(
    hardware: ExternalIoHardwareModel | undefined,
    points: readonly ExternalIoPoint[],
    editingPointId?: string
): ExternalIoHardwareModel['channels'] {
    const occupied = new Set(
        points.filter((point) => point.id !== editingPointId).map((point) => point.channel)
    );
    return (hardware?.channels ?? []).filter(
        (channel) =>
            !occupied.has(channel.channel) && (channel.kind !== 'DO' || channel.controllable)
    );
}

export function useExternalIoModels(enabled: boolean) {
    return useQuery({
        queryKey: ['protocol-external-io-models'],
        queryFn: ({ signal }) => api.getExternalIoModels(signal),
        enabled,
    });
}
