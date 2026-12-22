import { useQuery } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { createWebhook, deleteWebhook, getWebhooks, updateWebhook } from '../open_access.api';
import { accessQueryKeys } from '../open_access.service';
import type { Access } from '../open_access.types';

export const useOpenWebhooks = (accessKeyId?: string, options?: { enabled?: boolean }) =>
    useQuery({
        queryKey: [...accessQueryKeys.webhooks, accessKeyId],
        queryFn: ({ signal }) => getWebhooks(accessKeyId, signal),
        enabled: options?.enabled ?? true,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
export const useWebhookCreate = () =>
    useMutationWithMessage({
        mutationFn: createWebhook,
        successMessage: 'Webhook 已创建',
        invalidateKeys: [accessQueryKeys.keys, accessQueryKeys.webhooks],
    });
export const useWebhookUpdate = () =>
    useMutationWithMessage({
        mutationFn: ({ id, data }: { id: string; data: Access.WebhookSaveDto }) =>
            updateWebhook(id, data),
        successMessage: 'Webhook 已更新',
        invalidateKeys: [accessQueryKeys.webhooks, accessQueryKeys.logs],
    });
export const useWebhookDelete = () =>
    useMutationWithMessage({
        mutationFn: deleteWebhook,
        successMessage: 'Webhook 已删除',
        invalidateKeys: [accessQueryKeys.webhooks, accessQueryKeys.logs],
    });
