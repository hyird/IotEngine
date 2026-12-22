import { useQuery } from '@tanstack/react-query';
import { createQueryKeys } from '@/utils/query';
import { getDevices, getKeys } from './open_access.api';

const keys = createQueryKeys('open-access');
export const accessQueryKeys = {
    devices: [...keys.all, 'devices'] as const,
    keys: [...keys.all, 'keys'] as const,
    mqtt: [...keys.all, 'mqtt'] as const,
    webhooks: [...keys.all, 'webhooks'] as const,
    logs: [...keys.all, 'logs'] as const,
};

export const useOpenDevices = (options?: { enabled?: boolean }) =>
    useQuery({
        queryKey: accessQueryKeys.devices,
        queryFn: ({ signal }) => getDevices(signal),
        enabled: options?.enabled ?? true,
    });
export const useOpenKeys = (options?: { enabled?: boolean }) =>
    useQuery({
        queryKey: accessQueryKeys.keys,
        queryFn: ({ signal }) => getKeys(signal),
        enabled: options?.enabled ?? true,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
