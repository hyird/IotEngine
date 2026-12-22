import {
    type DebugRequestOptions,
    DebugTransport,
    debugTarget,
    EdgeDebugConnection,
} from '@/lib/edge_debug_connection';
import request from '@/lib/http';
import { createAuthLiveSubscriptions, createScopedSseSnapshotStream } from '@/lib/snapshot_request';
import type { PaginatedResult } from '@/types/pagination';
import {
    dtuChannelSchema,
    edgeGroupSchema,
    edgeIdSchema,
    edgeListQuerySchema,
    firmwareUpgradeSchema,
    ioControlSchema,
    logLevelSchema,
    modbusGatewaySchema,
    modbusGatewayResponseSchema,
    modbusGatewayPointsSchema,
    modbusGatewayOrderSchema,
    logsQuerySchema,
    networkSchema,
    nodeGroupSchema,
    nodeNameSchema,
    serialDebugOpenSchema,
    terminalSessionSchema,
    terminalSizeSchema,
} from './edge_node.schema';
import type { Edge, EdgeVpn } from './edge_node.types';

/** PLMN code → operator name table, served as a static asset from `web/public`. */
export async function getPlmnNames(signal?: AbortSignal): Promise<Record<string, string>> {
    const response = await fetch('/plmn_names.json', { signal });
    if (!response.ok) throw new Error('运营商名称表加载失败');
    return response.json();
}

export const reorderEdgeNodes = async (nodeIds: string[]) => {
    const ids = nodeIds.map((id) => edgeIdSchema.parse(id));
    if (ids.length < 2 || new Set(ids).size !== ids.length) throw new Error('节点排序无效');
    await request.put<void>('/v1/edge-nodes/order', { nodeIds: ids }, { _silent: true });
};

const edgePath = (id: string) => `/v1/edge-nodes/${edgeIdSchema.parse(id)}`;
export const getEdgeInventory = () =>
    createScopedSseSnapshotStream<Edge.Node[]>('/v1/edge-nodes/events', undefined, 'nodes');
export const observeEdgeDetail = (nodeId: string) =>
    createScopedSseSnapshotStream<Edge.Node>(
        '/v1/edge-nodes/events',
        { nodeId: edgeIdSchema.parse(nodeId) },
        'detail'
    );
export const queryEdgeList = (query?: Edge.Query, signal?: AbortSignal) =>
    request.get<PaginatedResult<Edge.Node>>('/v1/edge-nodes', {
        params: edgeListQuerySchema.parse(query ?? {}),
        signal,
    });
export const getEdgeDetail = (id: string, signal?: AbortSignal) =>
    request.get<Edge.Node>(edgePath(id), { signal });
export const getEdgeGroups = (signal?: AbortSignal) =>
    request.get<Edge.GroupItem[]>('/v1/edge-nodes/groups', { signal });
export const createEdgeGroup = (data: Edge.GroupSaveDto) =>
    request.post<void>('/v1/edge-nodes/groups', edgeGroupSchema.parse(data));
export const updateEdgeGroup = (id: string, data: Edge.GroupSaveDto) =>
    request.put<void>(
        `/v1/edge-nodes/groups/${edgeIdSchema.parse(id)}`,
        edgeGroupSchema.parse(data)
    );
export const deleteEdgeGroup = (id: string) =>
    request.delete<void>(`/v1/edge-nodes/groups/${edgeIdSchema.parse(id)}`);
export const getLogs = (nodeId: string, logs?: Edge.LogsQuery) =>
    createScopedSseSnapshotStream<Edge.Logs>(
        '/v1/edge-nodes/events',
        {
            nodeId: edgeIdSchema.parse(nodeId),
            logs: true,
            ...(logs ? logsQuerySchema.parse(logs) : {}),
        },
        'logs'
    );
export const captureLogs = (id: string) => request.post<void>(`${edgePath(id)}/logs/capture`);
export const setLogLevel = (id: string, data: Edge.LogLevelDto) =>
    request.put<void>(`${edgePath(id)}/logs/level`, logLevelSchema.parse(data));
export const setEnrollment = (id: string, status: 'approved', name?: string) =>
    request.put<void>(`${edgePath(id)}/enrollment`, { status, name });
export const deleteEnrollment = (id: string) => request.delete<void>(edgePath(id));
export const renameEdge = (id: string, data: Edge.NameDto) =>
    request.put<void>(`${edgePath(id)}/name`, nodeNameSchema.parse(data));
export const setEdgeGroup = (id: string, data: Edge.GroupDto) =>
    request.put<void>(`${edgePath(id)}/group`, nodeGroupSchema.parse(data));
export const configureNetwork = (id: string, data: Edge.NetworkDto) =>
    request.post<void>(`${edgePath(id)}/network`, networkSchema.parse(data));
export const syncDeviceConfig = (id: string) => request.post<void>(`${edgePath(id)}/sync`);
export const reuseFirmware = (
    id: string,
    sha256: string,
    sizeBytes: number,
    keepSettings: boolean
) =>
    request.post<Edge.FirmwareReuseResult>(`${edgePath(id)}/firmware/reuse`, {
        sha256,
        sizeBytes,
        keepSettings,
    });

export const uploadFirmware = async (
    id: string,
    data: Edge.FirmwareUpgradeDto,
    onProgress?: (progress: Edge.FirmwareUploadProgress) => void
): Promise<void> => {
    const value = firmwareUpgradeSchema.parse(data);
    await request.post<void>(`${edgePath(id)}/firmware`, value.file, {
        params: {
            fileName: value.file.name,
            sizeBytes: value.file.size,
            keepSettings: value.keepSettings,
        },
        headers: { 'Content-Type': 'application/octet-stream' },
        timeout: 600000,
        onUploadProgress: (loadedBytes, totalBytes) =>
            onProgress?.({
                loadedBytes,
                totalBytes,
                percent: totalBytes ? Math.round((loadedBytes * 100) / totalBytes) : 0,
            }),
    });
};
export const openSerialDebug = (id: string, path: string) =>
    requestDebugOperation<{ id: string }>('edge.serial.open', {
        ...serialDebugOpenSchema.parse({ path }),
        id: edgeIdSchema.parse(id),
    });

const nodeSession = (id: string, sessionId: string) => ({
    id: edgeIdSchema.parse(id),
    sessionId: edgeIdSchema.parse(sessionId),
});
export const getSerialEvents = (id: string, sessionId: string) =>
    createDebugSnapshotStream<{ events: unknown[]; cursor: number }>(
        'edge.serial.events.subscribe',
        nodeSession(id, sessionId)
    );
export const sendSerialCommand = (
    id: string,
    sessionId: string,
    command: Record<string, unknown>
) =>
    requestDebugOperation(
        'edge.serial.command',
        { ...nodeSession(id, sessionId), command },
        { _silent: true, timeout: 10000 }
    );
export const closeSerialDebug = (id: string, sessionId: string) =>
    requestDebugOperation('edge.serial.close', nodeSession(id, sessionId), {
        _silent: true,
        timeout: 5000,
    });

export const openTerminal = async (id: string, columns: number, rows: number) =>
    terminalSessionSchema.parse(
        await requestDebugOperation('edge.terminal.open', {
            id: edgeIdSchema.parse(id),
            ...terminalSizeSchema.parse({ columns, rows }),
        })
    );
export const getTerminalEvents = (id: string, sessionId: string) =>
    createDebugSnapshotStream<unknown>(
        'edge.terminal.events.subscribe',
        nodeSession(id, sessionId)
    );
export const writeTerminal = (id: string, sessionId: string, bytes: Uint8Array) => {
    if (bytes.length === 0 || bytes.length > 16384)
        throw new Error('终端单次输入必须为 1–16384 字节');
    return requestDebugOperation(
        'edge.terminal.write',
        {
            ...nodeSession(id, sessionId),
            content: btoa(String.fromCharCode(...bytes)),
        },
        { _silent: true, timeout: 10000 }
    );
};
export const resizeTerminal = (id: string, sessionId: string, columns: number, rows: number) =>
    requestDebugOperation(
        'edge.terminal.resize',
        {
            ...nodeSession(id, sessionId),
            ...terminalSizeSchema.parse({ columns, rows }),
        },
        { _silent: true, timeout: 10000 }
    );
export const acknowledgeTerminalOutput = (id: string, sessionId: string, sequence: number) =>
    requestDebugOperation(
        'edge.terminal.output.ack',
        { ...nodeSession(id, sessionId), sequence },
        { _silent: true, timeout: 10000 }
    );
export const keepTerminalAlive = (id: string, sessionId: string) =>
    requestDebugOperation('edge.terminal.keepalive', nodeSession(id, sessionId), {
        _silent: true,
        timeout: 10000,
    });
export const closeTerminal = (id: string, sessionId: string) =>
    requestDebugOperation('edge.terminal.close', nodeSession(id, sessionId), {
        _silent: true,
        timeout: 5000,
    });

export const getVpnNetworks = (signal?: AbortSignal) =>
    request.get<PaginatedResult<EdgeVpn.Network>>('/v1/vpn/networks', {
        params: { page: 1, pageSize: 100, status: 'enabled' },
        signal,
    });
export const getEdgeVpnState = (nodeId: string) =>
    createScopedSseSnapshotStream<Pick<EdgeVpn.Overview, 'peers' | 'routes'>>(
        '/v1/edge-nodes/events',
        { nodeId: edgeIdSchema.parse(nodeId), vpn: true },
        'vpn'
    );
export const createEdgeVpnPeer = (data: EdgeVpn.PeerCreateDto) =>
    request.post<{ id: string }>('/v1/vpn/peers', data);
export const syncEdgeVpnPeer = (peerId: string) =>
    request.post<void>(`/v1/vpn/peers/${edgeIdSchema.parse(peerId)}/sync`);
export const revokeEdgeVpnPeer = (peerId: string) =>
    request.post<void>(`/v1/vpn/peers/${edgeIdSchema.parse(peerId)}/revoke`);
export const updateEdgeVpnRoute = (routeId: string, data: Partial<EdgeVpn.RouteDto>) =>
    request.patch<void>(`/v1/vpn/routes/${edgeIdSchema.parse(routeId)}`, data);

export function authenticateDebugConnection(token: string) {
    return requestDebugOperation<void>(
        'edge.debug.authenticate',
        { token },
        { anonymous: true, _silent: true }
    );
}

let reportDebugError: ((message: string) => void) | undefined;

export function configureDebugErrorNotification(report: (message: string) => void) {
    reportDebugError = report;
}

async function requestDebugOperation<T = unknown>(
    event: string,
    data: unknown = {},
    options: DebugRequestOptions & { _silent?: boolean } = {}
): Promise<T> {
    try {
        return await edgeDebugConnection.request<T>(event, data, options);
    } catch (error) {
        if (!options._silent && !(error instanceof DOMException && error.name === 'AbortError'))
            reportDebugError?.(error instanceof Error ? error.message : '请求失败');
        throw error;
    }
}

export const edgeDebugConnection = new EdgeDebugConnection(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    return new WebSocket(`${protocol}//${window.location.host}/v1/edge-nodes/debug`);
});
const debugSubscriptions = createAuthLiveSubscriptions(new DebugTransport(edgeDebugConnection));

function createDebugSnapshotStream<T>(event: string, data: unknown = {}) {
    return debugSubscriptions.create<T>(debugTarget(event, data), event);
}

export const observeDtuChannels = (nodeId: string) =>
    createScopedSseSnapshotStream<Edge.DtuChannels>(
        '/v1/edge-nodes/events',
        { nodeId: edgeIdSchema.parse(nodeId), dtu: true },
        'dtu'
    );
export const saveDtuChannel = (id: string, data: Edge.DtuChannel) =>
    request.put<void>(`${edgePath(id)}/dtu`, dtuChannelSchema.parse(data));
export const deleteDtuChannel = (id: string, channelId: string) =>
    request.delete<void>(`${edgePath(id)}/dtu/${edgeIdSchema.parse(channelId)}`);

export const observeIoState = (nodeId: string) =>
    createScopedSseSnapshotStream<Edge.IoState>(
        '/v1/edge-nodes/events',
        { nodeId: edgeIdSchema.parse(nodeId), io: true },
        'io'
    );
export const controlIo = (id: string, data: Edge.IoControl) =>
    request.post<Edge.Task>(`${edgePath(id)}/io`, ioControlSchema.parse(data));

export const getModbusGateway = async (id: string, signal?: AbortSignal) =>
    modbusGatewayResponseSchema.parse(
        await request.get<Edge.ModbusGateway>(`${edgePath(id)}/modbus-gateway`, {
            signal,
            _silent: true,
        })
    );
export const configureModbusGateway = async (id: string, data: Edge.ModbusGateway) =>
    modbusGatewayResponseSchema.parse(
        await request.put<Edge.ModbusGateway>(
            `${edgePath(id)}/modbus-gateway`,
            modbusGatewaySchema.parse(data),
            { _silent: true }
        )
    );

export const getModbusGatewayPoints = async (id: string, signal?: AbortSignal) => {
    const pageSize = 8;
    const readPage = async (page: number) =>
        modbusGatewayPointsSchema.parse(
            await request.get<Edge.ModbusGatewayPoints>(`${edgePath(id)}/modbus-gateway/points`, {
                params: { page, pageSize },
                signal,
                _silent: true,
            })
        );
    const first = await readPage(1);
    if (
        first.page !== 1 ||
        first.pageSize !== pageSize ||
        first.list.length !== Math.min(pageSize, first.total)
    )
        throw new Error('网关映射读取不完整，请重新读取');
    const list = first.list;
    const identities = new Set(list.map((point) => `${point.deviceId}:${point.elementId}`));
    if (identities.size !== list.length) throw new Error('网关映射包含重复点位，请重新读取');
    for (let page = 2; list.length < first.total; page++) {
        signal?.throwIfAborted();
        const next = await readPage(page);
        if (
            next.total !== first.total ||
            next.mappingDigest !== first.mappingDigest ||
            next.orderSupported !== first.orderSupported
        )
            throw new Error('网关映射已变化，请重新读取');
        if (
            next.page !== page ||
            next.pageSize !== pageSize ||
            next.list.length !== Math.min(pageSize, first.total - list.length)
        )
            throw new Error('网关映射读取不完整，请重新读取');
        for (const point of next.list) {
            const identity = `${point.deviceId}:${point.elementId}`;
            if (identities.has(identity)) throw new Error('网关映射包含重复点位，请重新读取');
            identities.add(identity);
            list.push(point);
        }
    }
    return {
        list,
        total: first.total,
        mappingDigest: first.mappingDigest,
        orderSupported: first.orderSupported,
    };
};

export const reorderModbusGateway = async (id: string, data: Edge.ModbusGatewayOrder) =>
    request.post<void>(
        `${edgePath(id)}/modbus-gateway/order`,
        modbusGatewayOrderSchema.parse(data),
        { _silent: true }
    );
