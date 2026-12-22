import { type UseQueryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import type { RequestConfig } from '@/lib/http';
import type { Edge } from '@/pages/edge_node/edge_node.types';
import type { PaginatedResult } from '@/types/pagination';
import { fetchAllPages } from '@/utils/pagination';
import { orderPoints } from '@/utils/point_order';
import { createQueryKeys } from '@/utils/query';
import * as api from './protocol.api';
import type {
    ExpressionTestRequest,
    ExternalIoConfig,
    Protocol,
    SaveProtocolConfigParams,
} from './protocol.types';
import { protocolDerivedPoints, protocolPointRows } from './shared/points';

export function externalIoCompatible(
    config: ExternalIoConfig,
    node?: Pick<Edge.Node, 'model' | 'capability'>
): boolean {
    const io = node?.capability.externalIo;
    return (
        config.edgeNodeModel === node?.model &&
        io?.supported === true &&
        config.points.length > 0 &&
        config.points.every((point) =>
            io.channels.some(
                (channel) =>
                    channel.channel === point.channel &&
                    channel.kind === point.kind &&
                    (point.kind !== 'DO' || channel.controllable)
            )
        )
    );
}

/** 派生值公式试算：按填写的测试值由服务端计算结果与命中的单位条件。 */
export function useProtocolExpressionTest() {
    return useMutation({ mutationFn: (data: ExpressionTestRequest) => api.testExpression(data) });
}

/** 用服务端表达式解析器校验公式语法与变量绑定，失败时抛出服务端给出的原因。 */
export async function validateProtocolExpression(
    expression: string,
    aliases: readonly string[],
    signal?: AbortSignal
): Promise<void> {
    await api.validateExpression(
        { expression, variables: [...new Set(aliases.filter(Boolean))] },
        signal
    );
}

export function protocolPointOptions(item: Protocol.Item): { value: string; label: string }[] {
    const physical =
        item.protocol === 'SL651'
            ? (item.config.funcs ?? [])
                  .filter((func) => func.dir === 'UP')
                  .flatMap((func) => func.elements ?? [])
            : protocolPointRows(item);
    return physical.map((point) => ({ value: point.id, label: point.name }));
}

const MAX_PAGE_SIZE = 1000;

export const getAllProtocolConfigs = <P extends Protocol.Type = Protocol.Type>(
    params?: Protocol.Query & { protocol?: P },
    requestConfig?: RequestConfig
) => {
    const { page: _page, pageSize: _pageSize, ...filters } = params ?? {};
    return fetchAllPages(MAX_PAGE_SIZE, (page, pageSize) =>
        api.getList<P>(
            { ...filters, page, pageSize } as Protocol.Query & { protocol?: P },
            requestConfig
        )
    );
};

export const protocolQueryKeys = {
    ...createQueryKeys('protocol-configs'),
    list: (params?: Protocol.Query) => ['protocol-configs', 'list', params] as const,
};

export function useProtocolConfigList<P extends Protocol.Type = Protocol.Type>(
    params?: Protocol.Query & { protocol?: P },
    options?: Omit<UseQueryOptions<Protocol.ItemFor<P>[]>, 'queryKey' | 'queryFn'>
) {
    return useQuery({
        queryKey: protocolQueryKeys.list(params),
        queryFn: ({ signal }) => getAllProtocolConfigs<P>(params, { signal }),
        ...options,
    });
}

export function useProtocolConfigOptions(
    protocol: Protocol.Type,
    options?: Omit<UseQueryOptions<PaginatedResult<Protocol.Option>>, 'queryKey' | 'queryFn'>
) {
    return useQuery({
        queryKey: [...protocolQueryKeys.all, 'options', protocol],
        queryFn: ({ signal }) => api.getOptions(protocol, signal),
        ...options,
    });
}

export function useProtocolConfigDetail(
    id: string | undefined,
    options?: Omit<UseQueryOptions<Protocol.Item>, 'queryKey' | 'queryFn'>
) {
    return useQuery({
        queryKey: protocolQueryKeys.detail(id ?? ''),
        queryFn: ({ signal }) => api.getDetail(id as string, signal),
        enabled: Boolean(id),
        ...options,
    });
}

export function useProtocolConfigSave() {
    const queryClient = useQueryClient();
    return useSaveMutation<SaveProtocolConfigParams, Protocol.CreateDto, Protocol.UpdateDto>({
        createFn: api.create,
        updateFn: api.update,
        toUpdatePayload: (data) => {
            const { id, protocol: _protocol, ...rest } = data;
            if (rest.config) {
                const previous = queryClient
                    .getQueriesData<Protocol.Item[]>({
                        queryKey: [...protocolQueryKeys.all, 'list'],
                    })
                    .flatMap(([, items]) => items ?? [])
                    .find((item) => item.id === id);
                if (previous) {
                    const merged = { ...previous.config, ...rest.config };
                    const item = { ...previous, config: merged } as Protocol.Item;
                    rest.config = {
                        ...merged,
                        pointOrder: orderPoints(
                            [...protocolPointRows(item), ...protocolDerivedPoints(item)],
                            merged.pointOrder
                        ).map((point) => point.id),
                    };
                }
            }
            return rest as Protocol.UpdateDto;
        },
        createMessage: '创建成功',
        updateMessage: '更新成功',
        invalidateKeys: [protocolQueryKeys.all],
    });
}

export function useProtocolConfigDelete() {
    return useMutationWithMessage({
        mutationFn: api.remove,
        successMessage: '删除成功',
        invalidateKeys: [protocolQueryKeys.all],
    });
}
