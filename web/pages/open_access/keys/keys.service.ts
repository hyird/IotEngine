import { useMutationWithMessage } from '@/hooks/use_mutation';
import { createKey, deleteKey, rotateKey, updateKey } from '../open_access.api';
import { accessQueryKeys } from '../open_access.service';
import type { Access } from '../open_access.types';

const relatedKeys = [
    accessQueryKeys.keys,
    accessQueryKeys.webhooks,
    accessQueryKeys.mqtt,
    accessQueryKeys.logs,
];

export const useKeyCreate = () =>
    useMutationWithMessage({
        mutationFn: createKey,
        successMessage: '调用配置已创建，请立即保存 AccessKey',
        invalidateKeys: [accessQueryKeys.keys],
    });
export const useKeyUpdate = () =>
    useMutationWithMessage({
        mutationFn: ({ id, data }: { id: string; data: Access.KeySaveDto }) => updateKey(id, data),
        successMessage: '调用配置已更新',
        invalidateKeys: relatedKeys,
    });
export const useKeyRotate = () =>
    useMutationWithMessage({
        mutationFn: rotateKey,
        successMessage: 'AccessKey 已轮换，旧密钥立即失效',
        invalidateKeys: [accessQueryKeys.keys],
    });
export const useKeyDelete = () =>
    useMutationWithMessage({
        mutationFn: deleteKey,
        successMessage: '调用配置已删除',
        invalidateKeys: relatedKeys,
    });
