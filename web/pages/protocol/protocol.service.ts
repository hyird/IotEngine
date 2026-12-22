import { type UseQueryOptions, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { useMutationWithMessage, useSaveMutation } from '@/hooks/use_mutation';
import type { RequestConfig } from '@/lib/http';
import type { Edge } from '@/pages/edge_node/edge_node.types';
import type { PaginatedResult } from '@/types/pagination';
import { fetchAllPages } from '@/utils/pagination';
import { orderPoints } from '@/utils/point_order';
import { createQueryKeys } from '@/utils/query';
import type { ExternalIoConfig } from './external_io/external_io.types';
import * as api from './protocol.api';
import type {
    CreateProtocolConfigDto,
    ProtocolConfigFilter,
    ProtocolConfigItem,
    ProtocolConfigOption,
    ProtocolType,
    SaveProtocolConfigParams,
    UpdateProtocolConfigDto,
} from './protocol.types';
import { protocolPointRows } from './shared/points';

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
    return useMutation({ mutationFn: api.testExpression });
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

export function protocolPointOptions(item: ProtocolConfigItem): { value: string; label: string }[] {
    const physical =
        item.protocol === 'SL651'
            ? (item.config.funcs ?? [])
                  .filter((func) => func.dir === 'UP')
                  .flatMap((func) => func.elements ?? [])
            : protocolPointRows(item);
    return physical.map((point) => ({ value: point.id, label: point.name }));
}

const MAX_PAGE_SIZE = 1000;

export function getAllProtocolConfigs<P extends ProtocolType = ProtocolType>(
    protocol?: P,
    requestConfig?: RequestConfig
) {
    return fetchAllPages(MAX_PAGE_SIZE, (page, pageSize) =>
        api.getProtocolConfigPage<P>({ protocol, page, pageSize }, requestConfig)
    );
}

const keys = createQueryKeys('protocol-configs');
export const protocolQueryKeys = {
    ...keys,
    full: <P extends ProtocolType = ProtocolType>({ protocol }: ProtocolConfigFilter<P> = {}) =>
        [...keys.lists(), protocol] as const,
};

export function useAllProtocolConfigs<P extends ProtocolType>(
    filter: ProtocolConfigFilter<P>,
    enabled: boolean
) {
    return useQuery({
        queryKey: protocolQueryKeys.full(filter),
        queryFn: ({ queryKey: [, , protocol], signal }) =>
            getAllProtocolConfigs<P>(protocol, { signal }),
        enabled,
    });
}

// 创建接口不返回 ID；保存已等待列表刷新，直接读取最新缓存，避免再请求一次。
export function useProtocolConfigIdByName(protocol: ProtocolType) {
    const queryClient = useQueryClient();
    return (name: string) =>
        queryClient
            .getQueryData<ProtocolConfigItem[]>(protocolQueryKeys.full({ protocol }))
            ?.find((item) => item.name === name)?.id;
}

export function useProtocolConfigOptions(
    protocol: ProtocolType,
    options?: Omit<UseQueryOptions<PaginatedResult<ProtocolConfigOption>>, 'queryKey' | 'queryFn'>
) {
    return useQuery({
        queryKey: [...protocolQueryKeys.options(), protocol],
        queryFn: ({ signal }) => api.getOptions(protocol, signal),
        ...options,
    });
}

export function useProtocolConfigDetail(
    id: string | undefined,
    options?: Omit<UseQueryOptions<ProtocolConfigItem>, 'queryKey' | 'queryFn'>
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
    return useSaveMutation<
        SaveProtocolConfigParams,
        CreateProtocolConfigDto,
        UpdateProtocolConfigDto
    >({
        createFn: api.create,
        updateFn: api.update,
        toUpdatePayload: (data) => {
            const { id, protocol: _protocol, ...rest } = data;
            if (rest.config) {
                for (const [, items] of queryClient.getQueriesData<ProtocolConfigItem[]>({
                    queryKey: protocolQueryKeys.lists(),
                })) {
                    const previous = items?.find((item) => item.id === id);
                    if (!previous) continue;
                    const merged = { ...previous.config, ...rest.config };
                    const item = { ...previous, config: merged } as ProtocolConfigItem;
                    rest.config = {
                        ...merged,
                        pointOrder: orderPoints(
                            [...protocolPointRows(item), ...(merged.derivedPoints ?? [])],
                            merged.pointOrder
                        ).map((point) => point.id),
                    };
                    break;
                }
            }
            return rest;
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
