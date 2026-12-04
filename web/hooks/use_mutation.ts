/**
 * 通用 Mutation Hook
 */

import {
    type QueryKey,
    useQueryClient,
    useMutation as useReactMutation,
} from '@tanstack/react-query';
import { App } from 'antd';

interface MutationOptions<TData, TVariables> {
    mutationFn: (variables: TVariables) => Promise<TData>;
    successMessage?: string | ((data: TData, variables: TVariables) => string);
    errorMessage?: string | ((error: Error) => string);
    invalidateKeys?: QueryKey[];
    onSuccess?: (data: TData, variables: TVariables) => void;
    onError?: (error: Error, variables: TVariables) => void;
}

export function useMutationWithMessage<TData = void, TVariables = void>(
    options: MutationOptions<TData, TVariables>
) {
    const queryClient = useQueryClient();
    const { message } = App.useApp();

    return useReactMutation({
        mutationFn: options.mutationFn,
        onSuccess: async (data, variables) => {
            if (options.successMessage) {
                const msg =
                    typeof options.successMessage === 'function'
                        ? options.successMessage(data, variables)
                        : options.successMessage;
                message.success(msg);
            }

            if (options.invalidateKeys?.length) {
                await Promise.allSettled(
                    options.invalidateKeys.map((key) =>
                        queryClient.invalidateQueries({ queryKey: key })
                    )
                );
            }

            options.onSuccess?.(data, variables);
        },
        onError: (error: Error, variables) => {
            if (options.errorMessage) {
                const msg =
                    typeof options.errorMessage === 'function'
                        ? options.errorMessage(error)
                        : options.errorMessage;
                message.error(msg);
            }

            options.onError?.(error, variables);
        },
    });
}

interface SaveMutationOptions<TData, TCreateData, TUpdateData> {
    createFn: (data: TCreateData) => Promise<TData> | Promise<void>;
    updateFn: (id: string, data: TUpdateData) => Promise<TData> | Promise<void>;
    toUpdatePayload: (data: TData) => TUpdateData;
    createMessage?: string;
    updateMessage?: string;
    invalidateKeys?: QueryKey[];
}

export function useSaveMutation<TData, TCreateData, TUpdateData>(
    options: SaveMutationOptions<TData, TCreateData, TUpdateData>
) {
    const queryClient = useQueryClient();
    const { message } = App.useApp();

    return useReactMutation({
        mutationFn: async (data: TData & { id?: string }): Promise<void> => {
            if (data.id) {
                await options.updateFn(data.id, options.toUpdatePayload(data));
            } else {
                await options.createFn(data as unknown as TCreateData);
            }
        },
        onSuccess: async (_, variables) => {
            const isUpdate = !!(variables as TData & { id?: string }).id;
            const successMsg = isUpdate ? options.updateMessage : options.createMessage;
            if (successMsg) {
                message.success(successMsg);
            }

            if (options.invalidateKeys?.length) {
                await Promise.allSettled(
                    options.invalidateKeys.map((key) =>
                        queryClient.invalidateQueries({ queryKey: key })
                    )
                );
            }
        },
    });
}
