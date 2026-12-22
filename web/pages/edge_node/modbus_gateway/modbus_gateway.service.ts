import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useMutationWithMessage } from '@/hooks/use_mutation';
import { HttpRequestError } from '@/lib/http';
import {
    configureModbusGateway,
    getModbusGateway,
    getModbusGatewayPoints,
    reorderModbusGateway,
} from '../edge_node.api';
import type { Edge } from '../edge_node.types';

const modbusGatewayKey = (id: string) => ['edge', 'modbus-gateway', id] as const;

export function isGatewayUpgradeError(error: unknown) {
    return error instanceof HttpRequestError && error.code === 17004;
}

export function useReorderModbusGateway(id: string) {
    const client = useQueryClient();
    return useMutationWithMessage({
        mutationFn: async (data: Edge.ModbusGatewayOrder) => {
            await reorderModbusGateway(id, data);
            await client.invalidateQueries({ queryKey: [...modbusGatewayKey(id), 'points'] });
        },
        successMessage: '节点已保存寄存器排序，请同步更新 PLC/组态地址',
    });
}

export const useModbusGateway = (id: string, online: boolean) =>
    useQuery({
        queryKey: modbusGatewayKey(id),
        queryFn: ({ signal }) => getModbusGateway(id, signal),
        enabled: online,
        retry: false,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
export function useConfigureModbusGateway(id: string) {
    const client = useQueryClient();
    return useMutationWithMessage({
        mutationFn: (data: Edge.ModbusGateway) => configureModbusGateway(id, data),
        successMessage: '节点已保存并应用 Modbus 网关配置',
        onSuccess: async (data) => {
            client.setQueryData(modbusGatewayKey(id), data);
            await client.invalidateQueries({ queryKey: [...modbusGatewayKey(id), 'points'] });
        },
    });
}

export const useModbusGatewayPoints = (id: string, revision: number, enabled: boolean) =>
    useQuery({
        queryKey: [...modbusGatewayKey(id), 'points', revision],
        queryFn: ({ signal }) => getModbusGatewayPoints(id, signal),
        enabled,
        retry: false,
        refetchOnWindowFocus: false,
        refetchOnReconnect: false,
    });
