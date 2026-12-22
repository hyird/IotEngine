import { useQuery } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { createMqtt, deleteMqtt, getMqtt, updateMqtt } from '../open_access.api';
import { accessQueryKeys } from '../open_access.service';
import type { Access } from '../open_access.types';

export const useOpenMqtt = (options?: { enabled?: boolean }) =>
    useQuery({
        queryKey: accessQueryKeys.mqtt,
        queryFn: ({ signal }) => getMqtt(signal),
        enabled: options?.enabled ?? true,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
export const useMqttCreate = () =>
    useMutationWithMessage({
        mutationFn: createMqtt,
        successMessage: 'MQTT 配置已创建',
        invalidateKeys: [accessQueryKeys.mqtt],
    });
export const useMqttUpdate = () =>
    useMutationWithMessage({
        mutationFn: ({ id, data }: { id: string; data: Access.MqttSaveDto }) =>
            updateMqtt(id, data),
        successMessage: 'MQTT 配置已更新',
        invalidateKeys: [accessQueryKeys.mqtt, accessQueryKeys.logs],
    });
export const useMqttDelete = () =>
    useMutationWithMessage({
        mutationFn: deleteMqtt,
        successMessage: 'MQTT 配置已删除',
        invalidateKeys: [accessQueryKeys.mqtt, accessQueryKeys.logs],
    });
