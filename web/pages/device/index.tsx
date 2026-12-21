import {
    ApartmentOutlined,
    PlusOutlined,
    ReloadOutlined,
    ShareAltOutlined,
} from '@ant-design/icons';
import { replaceEqualDeep } from '@tanstack/react-query';
import {
    Alert,
    App,
    Button,
    Card,
    Empty,
    Flex,
    Input,
    Result,
    Skeleton,
    Space,
    Tag,
    Tooltip,
} from 'antd';
import type { CSSProperties, ReactNode } from 'react';
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { usePermissions } from '@/hooks/use_permission';
import { useAuthStore } from '@/store/auth_store';
import { useLinkOptions } from '../link/link.service';
import type { Link } from '../link/link.types';
import { DeviceFormModal, type DeviceFormValues } from './components/device_form_modal';
import { DEVICE_CARD_GRID_CLASS, DeviceGrid } from './components/device_grid';
import { DeviceGroupPanel } from './components/device_group_panel';
import { DeviceHistoryModal } from './components/device_history_modal';
import { DeviceShareDrawer } from './components/device_share_drawer';
import { saveDeviceSchema } from './device.schema';
import {
    isDeviceOnline,
    mergeDeviceRealtimeSnapshot,
    sortDevices,
    summarizeDeviceCommandResult,
    useDeviceCommand,
    useDeviceCommandResults,
    useDeviceDelete,
    useDeviceDetailLoader,
    useDeviceGroupTreeWithCount,
    useDeviceList,
    useDeviceRealtimeSnapshot,
    useDeviceReorder,
    useDeviceSave,
} from './device.service';
import type { Device, DeviceGroup } from './device.types';

export { validateValue } from './components/command_popover';

const { Search } = Input;
const EMPTY_DEVICE_LIST: Device.Overview[] = [];
const EMPTY_GROUP_TREE: DeviceGroup.TreeItem[] = [];
const EMPTY_LINK_OPTIONS: Link.Item[] = [];
const EMPTY_COMMAND_OPERATIONS: Device.CommandOperation[] = [];
const EMPTY_COMMAND_IDS: string[] = [];
const DEVICE_ORDER_STORAGE_KEY = 'iot:device-card-order:v1';

interface DeviceProtocolStats {
    total: number;
    online: number;
    offline: number;
    enabled: number;
}

interface DeviceStats extends DeviceProtocolStats {
    byProtocol: Record<string, DeviceProtocolStats>;
}

const createDeviceStats = (): DeviceStats => ({
    total: 0,
    online: 0,
    offline: 0,
    enabled: 0,
    byProtocol: {},
});

interface DeviceGroupStats extends DeviceProtocolStats {}

const createGroupStats = (): DeviceGroupStats => ({ total: 0, online: 0, offline: 0, enabled: 0 });

const accumulateStats = <T extends DeviceProtocolStats>(stats: T, device: Device.Overview) => {
    stats.total++;
    if (isDeviceOnline(device)) stats.online++;
    else stats.offline++;
    if (device.status === 'enabled') stats.enabled++;
};

const buildDeviceStats = (devices: Device.Overview[]) => {
    const stats = createDeviceStats();
    for (const device of devices) {
        accumulateStats(stats, device);
        const protocol = device.protocol_type || device.protocol_name || '未知';
        stats.byProtocol[protocol] ??= { total: 0, online: 0, offline: 0, enabled: 0 };
        accumulateStats(stats.byProtocol[protocol], device);
    }
    return stats;
};

const buildGroupIndex = (groups: DeviceGroup.TreeItem[]) => {
    const index = new Map<string, DeviceGroup.TreeItem>();
    const walk = (nodes: DeviceGroup.TreeItem[]) => {
        for (const node of nodes) {
            index.set(node.id, node);
            if (node.children?.length) walk(node.children);
        }
    };
    walk(groups);
    return index;
};

const buildGroupScopeIds = (group?: DeviceGroup.TreeItem) => {
    const scope = new Set<string>();
    const walk = (node: DeviceGroup.TreeItem) => {
        scope.add(node.id);
        node.children?.forEach(walk);
    };
    if (group) walk(group);
    return scope;
};

const buildGroupStats = (
    groups: DeviceGroup.TreeItem[],
    deviceMap: Map<string, Device.Overview[]>
) => {
    const result = new Map<string, DeviceGroupStats>();
    const walk = (group: DeviceGroup.TreeItem): DeviceGroupStats => {
        const stats = createGroupStats();
        for (const device of deviceMap.get(group.id) ?? EMPTY_DEVICE_LIST) {
            accumulateStats(stats, device);
        }
        for (const child of group.children ?? []) {
            const childStats = walk(child);
            stats.total += childStats.total;
            stats.online += childStats.online;
            stats.offline += childStats.offline;
            stats.enabled += childStats.enabled;
        }
        result.set(group.id, stats);
        return stats;
    };
    groups.forEach(walk);
    return result;
};

/**
 * 设备管理页面。
 */
const DevicePage = () => {
    const { modal, message } = App.useApp();
    const token = useAuthStore((state) => state.token);
    const { has } = usePermissions();
    const canQuery = has('iot:device:query');
    const canAdd = has('iot:device:add');
    const canManageGroup =
        has('iot:device-group:add') ||
        has('iot:device-group:edit') ||
        has('iot:device-group:delete');
    const [debugDeviceId, setDebugDeviceId] = useState<string>();
    const [searchText, setSearchText] = useState('');
    const [keyword, setKeyword] = useState('');
    const [selectedGroupId, setSelectedGroupId] = useState<string | null>(null);
    const formVersion = useRef(0);
    const [form, setForm] = useState<{
        version: number;
        open: boolean;
        editing: Device.Overview | null;
    } | null>(null);
    useLayoutEffect(() => {
        if (!canQuery) setForm(null);
        return () => {
            formVersion.current++;
        };
    }, [canQuery]);
    const [sharing, setSharing] = useState<{
        kind: 'device' | 'group';
        id: string;
        name: string;
    } | null>(null);
    const [historyDevice, setHistoryDevice] = useState<Device.Overview | null>(null);
    const [commandPopoverOpen, setCommandPopoverOpen] = useState(false);
    const [commandDevice, setCommandDevice] = useState<Device.Overview | null>(null);
    const [commandFunc, setCommandFunc] = useState<Device.CommandOperation | null>(null);
    const [commandLoadingId, setCommandLoadingId] = useState<string>();
    const [submittedCommand, setSubmittedCommand] = useState<{
        ids: string[];
        complete: boolean;
        unknown?: boolean;
        unknownMessage?: string;
        tracking?: boolean;
    } | null>(null);
    const submitCommand = useDeviceCommand();
    const canTrackCommandResults =
        !!token &&
        canQuery &&
        !!submittedCommand &&
        (!submittedCommand.complete || submittedCommand.tracking === true);
    const commandIds =
        canTrackCommandResults && submittedCommand ? submittedCommand.ids : EMPTY_COMMAND_IDS;
    const commandResults = useDeviceCommandResults(commandIds, canTrackCommandResults);
    const commandPending = submitCommand.isPending;
    useEffect(() => {
        if (!submittedCommand || !token || !canQuery) return;
        if (commandResults.error) {
            if (submittedCommand.unknown) {
                if (submittedCommand.tracking) {
                    message.error(commandResults.error.message || '指令结果连接失败');
                    setSubmittedCommand({ ...submittedCommand, tracking: false });
                }
            } else {
                message.error(commandResults.error.message || '指令结果连接失败');
                setSubmittedCommand(null);
            }
            return;
        }
        if (!commandResults.data?.complete) return;
        const unknownStatuses = commandResults.data.statuses.filter(
            (status) => status.status === 'UNKNOWN'
        );
        if (unknownStatuses.length) {
            if (!submittedCommand.unknown) {
                const warning = summarizeDeviceCommandResult({
                    ...commandResults.data,
                    statuses: unknownStatuses,
                });
                setSubmittedCommand({
                    ...submittedCommand,
                    complete: true,
                    unknown: true,
                    unknownMessage: warning.message,
                    tracking: true,
                });
            }
            return;
        }
        const summary = summarizeDeviceCommandResult(commandResults.data);
        if (summary.failed) message.error(summary.message);
        else message.success(summary.message);
        setSubmittedCommand(null);
    }, [canQuery, commandResults.data, commandResults.error, message, submittedCommand, token]);
    useEffect(() => {
        if (!submittedCommand) return;
        if (!token) {
            setSubmittedCommand(null);
            return;
        }
        if (canQuery) return;
        if (submittedCommand.unknown) {
            if (submittedCommand.tracking) {
                setSubmittedCommand({ ...submittedCommand, tracking: false });
            }
            return;
        }
        setSubmittedCommand(null);
    }, [canQuery, submittedCommand, token]);
    const unknownCommandWarning = submittedCommand?.unknown ? (
        <Alert
            type="warning"
            showIcon
            closable
            title={submittedCommand.unknownMessage}
            description={
                canTrackCommandResults
                    ? '正在监听该指令的后续实时结果；请核对设备状态，勿直接重发。关闭此提示会停止跟踪。'
                    : '实时跟踪已停止；请核对设备状态，勿直接重发。'
            }
            onClose={() => setSubmittedCommand(null)}
            className="mb-3"
        />
    ) : null;
    const sendCommand = useCallback(
        (deviceId: string, command: Device.Command) => {
            if (commandPending) return;
            if (submittedCommand?.unknown) {
                message.warning('请先核对设备状态并关闭结果未知警示，再下发新指令；勿直接重发');
                return;
            }
            submitCommand.mutate(
                { deviceId, data: command },
                {
                    onSuccess: (accepted) => {
                        setSubmittedCommand({ ids: accepted.command_ids, complete: false });
                        setCommandPopoverOpen(false);
                    },
                }
            );
        },
        [commandPending, message, submittedCommand, submitCommand]
    );
    const scrollContainerRef = useRef<HTMLDivElement>(null);
    const {
        data,
        isLoading,
        error: listError,
        connectionError: listConnectionError,
        isFetching: isListFetching,
        refetch,
    } = useDeviceList({
        enabled: canQuery,
        // Device metadata is stable between edits. Realtime snapshots below keep the page fresh
        // without repeatedly rebuilding and transferring the complete device list.
    });
    const {
        data: realtimeSnapshotData,
        error: realtimeError,
        connectionError: realtimeConnectionError,
        isFetching: isRealtimeSnapshotFetching,
        refetch: refetchRealtimeSnapshot,
    } = useDeviceRealtimeSnapshot({
        enabled: canQuery && !!data,
    });
    const {
        data: groupTree = EMPTY_GROUP_TREE,
        isLoading: isGroupTreeLoading,
        connectionError: groupsConnectionError,
        refetch: refetchGroups,
    } = useDeviceGroupTreeWithCount({ enabled: canQuery });
    const { data: linkOptions = EMPTY_LINK_OPTIONS, refetch: refetchLinks } = useLinkOptions({
        enabled: canQuery,
    });
    const saveMutation = useDeviceSave();
    const { mutateAsync: deleteDevice } = useDeviceDelete();
    const reorderMutation = useDeviceReorder();
    const loadDeviceDetail = useDeviceDetailLoader();
    const [localDeviceOrder, setLocalDeviceOrder] = useState<string[]>(() => {
        try {
            const stored = window.localStorage.getItem(DEVICE_ORDER_STORAGE_KEY);
            const parsed = stored ? JSON.parse(stored) : null;
            return Array.isArray(parsed)
                ? parsed.filter((item): item is string => typeof item === 'string')
                : [];
        } catch {
            return [];
        }
    });
    const committedDevices = useRef<Device.Overview[]>([]);
    const deviceList = useMemo(() => {
        const realtimeSnapshotById = new Map(
            (realtimeSnapshotData?.list ?? []).map((device) => [device.id, device] as const)
        );
        const merged = (data?.list ?? EMPTY_DEVICE_LIST).map((device) =>
            mergeDeviceRealtimeSnapshot(device, realtimeSnapshotById.get(device.id))
        );
        const ordered = sortDevices(merged, localDeviceOrder);
        // Keep unchanged card props stable when another device reports a value.
        return replaceEqualDeep(committedDevices.current, ordered);
    }, [data, localDeviceOrder, realtimeSnapshotData]);
    useLayoutEffect(() => {
        committedDevices.current = deviceList;
    }, [deviceList]);
    const isFetching = isListFetching || isRealtimeSnapshotFetching;
    const linkById = useMemo(
        () => new Map(linkOptions.map((link) => [link.id, link])),
        [linkOptions]
    );
    useEffect(() => {
        const hasStaleConnectedLink = deviceList.some((device) => {
            if (device.edge_node_id || !device.link_id || !device.connected) return false;
            const link = linkById.get(device.link_id);
            if (!link) return false;
            const state = device.target_id
                ? link.endpoint.targets.find((item) => item.id === device.target_id)?.runtime?.state
                : link.runtime?.state;
            return state !== 'connected' && state !== 'listening';
        });
        if (hasStaleConnectedLink) void refetchLinks();
    }, [deviceList, linkById, refetchLinks]);

    const groupIndex = useMemo(() => buildGroupIndex(groupTree), [groupTree]);
    const selectedGroup = useMemo(
        () =>
            selectedGroupId && selectedGroupId !== 'ungrouped'
                ? groupIndex.get(selectedGroupId)
                : undefined,
        [groupIndex, selectedGroupId]
    );
    const selectedScope = useMemo(() => buildGroupScopeIds(selectedGroup), [selectedGroup]);
    const ungroupedCount = useMemo(
        () => deviceList.filter((device) => !device.group_id).length,
        [deviceList]
    );
    const scopedDevices = useMemo(() => {
        if (selectedGroupId === null) return deviceList;
        if (selectedGroupId === 'ungrouped') return deviceList.filter((device) => !device.group_id);
        return deviceList.filter(
            (device) => !!device.group_id && selectedScope.has(device.group_id)
        );
    }, [deviceList, selectedGroupId, selectedScope]);
    const normalizedKeyword = keyword.trim().toLowerCase();
    const scrollScopeKey = `${selectedGroupId ?? 'all'}:${normalizedKeyword}`;
    const previousScrollScopeKeyRef = useRef(scrollScopeKey);
    useLayoutEffect(() => {
        if (previousScrollScopeKeyRef.current !== scrollScopeKey && scrollContainerRef.current) {
            scrollContainerRef.current.scrollTop = 0;
        }
        previousScrollScopeKeyRef.current = scrollScopeKey;
    }, [scrollScopeKey]);
    const filteredDevices = useMemo(() => {
        if (!normalizedKeyword) return scopedDevices;
        return scopedDevices.filter((device) =>
            [device.name, device.device_code, device.protocol_name].some((value) =>
                value?.toLowerCase().includes(normalizedKeyword)
            )
        );
    }, [normalizedKeyword, scopedDevices]);
    const stats = useMemo(() => buildDeviceStats(scopedDevices), [scopedDevices]);
    const protocolStatsEntries = useMemo(
        () => Object.entries(stats.byProtocol),
        [stats.byProtocol]
    );
    const visibleDeviceMap = useMemo(() => {
        const map = new Map<string, Device.Overview[]>();
        for (const device of filteredDevices) {
            if (!device.group_id) continue;
            const devices = map.get(device.group_id) ?? [];
            devices.push(device);
            map.set(device.group_id, devices);
        }
        return map;
    }, [filteredDevices]);
    const groupStats = useMemo(
        () => buildGroupStats(groupTree, visibleDeviceMap),
        [groupTree, visibleDeviceMap]
    );
    const groupRoots = useMemo(() => {
        if (selectedGroupId === 'ungrouped') return [];
        if (selectedGroupId !== null) return selectedGroup ? [selectedGroup] : [];
        return groupTree;
    }, [groupTree, selectedGroup, selectedGroupId]);
    const ungroupedDevices = useMemo(
        () => filteredDevices.filter((device) => !device.group_id),
        [filteredDevices]
    );
    const applySearch = useCallback((value: string) => {
        setSearchText(value);
        setKeyword(value.trim());
    }, []);
    const openCreate = () => {
        setForm({ version: ++formVersion.current, open: true, editing: null });
    };
    const openEdit = useCallback(
        async (device: Device.Overview) => {
            const version = ++formVersion.current;
            try {
                const detail = await loadDeviceDetail(device.id);
                if (version !== formVersion.current) return;
                if (detail.id !== device.id || detail.can_edit === false) {
                    message.error('设备信息或编辑权限已变更，请刷新后重试');
                    return;
                }
                setForm({ version, open: true, editing: { ...device, ...detail } });
            } catch (error) {
                if (version !== formVersion.current) return;
                message.error((error as Error).message || '加载设备配置失败');
            }
        },
        [loadDeviceDetail, message]
    );
    const openShare = useCallback((device: Device.Overview) => {
        setSharing({ kind: 'device', id: device.id, name: device.name });
    }, []);
    const openHistory = useCallback((device: Device.Overview) => {
        setHistoryDevice(device);
    }, []);
    const openGroupShare = useCallback((group: DeviceGroup.TreeItem) => {
        setSharing({ kind: 'group', id: group.id, name: group.name });
    }, []);
    const openDebugDevice = useCallback((deviceId: string) => {
        setDebugDeviceId(deviceId);
    }, []);
    const closeDebugDevice = useCallback((deviceId: string) => {
        setDebugDeviceId((current) => (current === deviceId ? undefined : current));
    }, []);
    const closeForm = () => {
        if (!form || form.version !== formVersion.current) return;
        formVersion.current++;
        setForm({ ...form, open: false });
    };
    const save = (values: DeviceFormValues) => {
        if (!form?.open || form.version !== formVersion.current) return;
        const parsed = saveDeviceSchema.safeParse(values);
        if (!parsed.success) {
            message.error(parsed.error.issues[0]?.message ?? '固有属性无效');
            return;
        }
        saveMutation.mutate(
            { ...values, parameters: parsed.data.parameters, id: form.editing?.id },
            { onSuccess: closeForm }
        );
    };
    const remove = useCallback(
        (device: Device.Overview) => {
            modal.confirm({
                title: `确认删除设备「${device.name}」吗？`,
                content: '删除后设备将停止数据采集，历史数据仍会保留。此操作不可撤销。',
                okText: '确定删除',
                okButtonProps: { danger: true },
                onOk: () => deleteDevice(device.id),
            });
        },
        [deleteDevice, modal]
    );
    const unavailable = useCallback(() => message.info('拓扑视图暂未开放'), [message]);
    const openCommandPopover = useCallback(
        async (device: Device.Overview) => {
            if (!device.can_command || device.remote_control === false) return;
            setCommandLoadingId(device.id);
            try {
                const detail = await loadDeviceDetail(device.id);
                const operations = detail.commandOperations ?? EMPTY_COMMAND_OPERATIONS;
                if (!operations.length) {
                    message.info('当前协议没有可下发要素');
                    return;
                }
                setCommandDevice({ ...device, ...detail });
                setCommandFunc(operations.length === 1 ? operations[0] : null);
                setCommandPopoverOpen(true);
            } catch {
                message.error('加载下发要素失败');
            } finally {
                setCommandLoadingId(undefined);
            }
        },
        [loadDeviceDetail, message]
    );
    const selectCommandOperation = useCallback((operation: Device.CommandOperation) => {
        setCommandFunc(operation);
    }, []);
    const closeCommandPopover = useCallback(() => {
        setCommandPopoverOpen(false);
        setCommandDevice(null);
        setCommandFunc(null);
    }, []);
    const handleReorderDevices = useCallback(
        (sectionDevices: readonly Device.Overview[], orderedIds: string[]) => {
            const sectionSet = new Set(sectionDevices.map((device) => device.id));
            setLocalDeviceOrder((previous) => {
                const currentIds = deviceList.map((device) => device.id);
                const base = previous.length
                    ? [
                          ...previous.filter((id) => currentIds.includes(id)),
                          ...currentIds.filter((id) => !previous.includes(id)),
                      ]
                    : currentIds;
                let replacementIndex = 0;
                const next = base.map((id) =>
                    sectionSet.has(id) ? (orderedIds[replacementIndex++] ?? id) : id
                );
                try {
                    window.localStorage.setItem(DEVICE_ORDER_STORAGE_KEY, JSON.stringify(next));
                } catch {
                    // Ignore localStorage quota errors.
                }
                return next;
            });
            if (
                has('iot:device:edit') &&
                sectionDevices.every((device) => device.can_edit !== false)
            ) {
                reorderMutation.mutate({ device_ids: orderedIds });
            }
        },
        [deviceList, has, reorderMutation]
    );
    const renderDeviceCards = (devices: Device.Overview[]) => (
        <DeviceGrid
            debugDeviceId={debugDeviceId}
            onOpenDebug={openDebugDevice}
            onCloseDebug={closeDebugDevice}
            devices={devices}
            sortDisabled={Boolean(normalizedKeyword)}
            onReorder={handleReorderDevices}
            linkById={linkById}
            onHistory={openHistory}
            onShare={openShare}
            onEdit={openEdit}
            onRemove={remove}
            commandPopoverOpen={commandPopoverOpen}
            commandDeviceId={commandDevice?.id}
            commandDevice={commandDevice}
            commandFunc={commandFunc}
            commandLoadingId={commandLoadingId}
            commandPending={commandPending}
            onSubmitCommand={sendCommand}
            onOpenCommandPopover={openCommandPopover}
            onSelectCommandOperation={selectCommandOperation}
            onCloseCommandPopover={closeCommandPopover}
        />
    );
    const renderSectionStats = (sectionStats: DeviceGroupStats) => (
        <Space size={4} wrap>
            <Tag color="blue" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                {sectionStats.total} 个
            </Tag>
            {sectionStats.online > 0 && (
                <Tag color="green" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                    {sectionStats.online} 在线
                </Tag>
            )}
            {sectionStats.offline > 0 && (
                <Tag color="red" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                    {sectionStats.offline} 离线
                </Tag>
            )}
            {sectionStats.enabled > 0 && (
                <Tag color="purple" className="!m-0 !px-1.5 !py-0 !text-xs !leading-5">
                    {sectionStats.enabled} 已启用
                </Tag>
            )}
        </Space>
    );
    const renderGroupSection = (group: DeviceGroup.TreeItem, depth = 0): ReactNode => {
        const sectionStats = groupStats.get(group.id);
        if (!sectionStats?.total) return null;
        const directDevices = visibleDeviceMap.get(group.id) ?? [];
        const visibleChildren = (group.children ?? []).filter(
            (child) => (groupStats.get(child.id)?.total ?? 0) > 0
        );
        return (
            <section
                key={group.id}
                className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5 [margin-left:var(--group-depth-offset)]"
                style={
                    {
                        '--group-depth-offset': depth > 0 ? `${Math.min(depth, 3) * 12}px` : '0px',
                    } as CSSProperties
                }
            >
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="text-[13px] font-semibold leading-5 text-slate-800">
                        {group.name}
                    </div>
                    <Space size={4} wrap>
                        {renderSectionStats(sectionStats)}
                        {group.can_share && (
                            <Tooltip title="分享整个设备分组">
                                <Button
                                    type="text"
                                    size="small"
                                    className="!h-6 !w-6 !p-0"
                                    icon={<ShareAltOutlined />}
                                    onClick={() => openGroupShare(group)}
                                />
                            </Tooltip>
                        )}
                    </Space>
                </Flex>
                {directDevices.length > 0 && renderDeviceCards(directDevices)}
                {visibleChildren.length > 0 && (
                    <div className="mt-2.5 flex flex-col gap-2.5">
                        {visibleChildren.map((child) => renderGroupSection(child, depth + 1))}
                    </div>
                )}
            </section>
        );
    };
    const renderUngroupedSection = (devices: Device.Overview[]) => {
        if (!devices.length) return null;
        return (
            <section className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5">
                <Flex justify="space-between" align="center" gap={8} wrap>
                    <div className="min-w-0 text-[13px] font-semibold leading-5 text-slate-800">
                        未分组
                    </div>
                    {renderSectionStats(buildDeviceStats(devices))}
                </Flex>
                {renderDeviceCards(devices)}
            </section>
        );
    };
    if (!canQuery) {
        return (
            <PageContainer>
                {unknownCommandWarning}
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询设备列表的权限，请联系管理员"
                />
            </PageContainer>
        );
    }
    if (listError || realtimeError) {
        return (
            <PageContainer>
                {unknownCommandWarning}
                <Result
                    status="error"
                    title="设备数据加载失败"
                    subTitle={(listError ?? realtimeError)?.message}
                    extra={
                        <Button
                            onClick={() => void Promise.all([refetch(), refetchRealtimeSnapshot()])}
                        >
                            重新加载
                        </Button>
                    }
                />
            </PageContainer>
        );
    }
    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <h3 className="m-0 text-base font-medium">设备管理</h3>
                    <Space wrap>
                        <DeviceGroupPanel
                            groups={groupTree}
                            loading={isGroupTreeLoading}
                            selectedGroupId={selectedGroupId}
                            onSelect={setSelectedGroupId}
                            canManageGroup={canManageGroup}
                            ungroupedCount={ungroupedCount}
                            onShare={openGroupShare}
                        />
                        <Search
                            allowClear
                            enterButton
                            value={searchText}
                            placeholder="设备名称 / 编码 / 类型"
                            onChange={(event) => {
                                const value = event.target.value;
                                setSearchText(value);
                                if (!value) setKeyword('');
                            }}
                            onSearch={applySearch}
                            className="w-60"
                        />
                        <Tooltip title="拓扑视图">
                            <Button icon={<ApartmentOutlined />} onClick={unavailable} />
                        </Tooltip>
                        <Tooltip title="刷新">
                            <Button
                                icon={<ReloadOutlined />}
                                onClick={() => {
                                    void Promise.all([refetch(), refetchRealtimeSnapshot()]);
                                }}
                                loading={isFetching}
                            />
                        </Tooltip>
                        {canAdd && (
                            <Button type="primary" icon={<PlusOutlined />} onClick={openCreate}>
                                新建设备
                            </Button>
                        )}
                    </Space>
                </div>
            }
        >
            {unknownCommandWarning}
            <LiveQueryError
                error={listConnectionError ?? realtimeConnectionError ?? groupsConnectionError}
                retry={
                    listConnectionError
                        ? refetch
                        : realtimeConnectionError
                          ? refetchRealtimeSnapshot
                          : refetchGroups
                }
                loading={isListFetching || isRealtimeSnapshotFetching}
            />
            <div
                ref={scrollContainerRef}
                className="min-h-0 flex-1 overflow-y-auto overflow-x-hidden"
            >
                <div className="mb-2.5 grid grid-cols-2 gap-2 xl:grid-cols-4">
                    {[
                        {
                            label: '设备总数',
                            value: stats.total,
                            className: 'text-blue-600',
                            tag: 'blue',
                            field: 'total',
                        },
                        {
                            label: '在线设备',
                            value: stats.online,
                            className: 'text-green-600',
                            tag: 'green',
                            field: 'online',
                        },
                        {
                            label: '离线设备',
                            value: stats.offline,
                            className: 'text-red-500',
                            tag: 'red',
                            field: 'offline',
                        },
                        {
                            label: '已启用',
                            value: stats.enabled,
                            className: 'text-slate-700',
                            tag: 'default',
                            field: 'enabled',
                        },
                    ].map((item) => (
                        <Card
                            key={item.label}
                            size="small"
                            className="min-w-0"
                            classNames={{ body: '!px-3 !py-2' }}
                        >
                            <Flex justify="space-between" align="center" className="mb-1">
                                <span className="text-xs text-slate-500">{item.label}</span>
                                <span
                                    className={`text-base font-semibold leading-5 tabular-nums ${item.className}`}
                                >
                                    {item.value}
                                    {item.field !== 'total' && (
                                        <span className="text-xs font-normal text-slate-400">
                                            /{stats.total}
                                        </span>
                                    )}
                                </span>
                            </Flex>
                            <Flex gap={4} wrap>
                                {protocolStatsEntries.map(([protocol, protocolStats]) => (
                                    <Tag
                                        key={protocol}
                                        color={item.tag}
                                        className="!m-0 !px-1.5 !py-0 !text-[11px] !leading-[18px]"
                                    >
                                        {protocol}:{' '}
                                        {protocolStats[item.field as keyof DeviceProtocolStats]}
                                        {item.field !== 'total' && `/${protocolStats.total}`}
                                    </Tag>
                                ))}
                            </Flex>
                        </Card>
                    ))}
                </div>

                {isLoading && filteredDevices.length === 0 ? (
                    <div className={DEVICE_CARD_GRID_CLASS}>
                        {['first', 'second', 'third', 'fourth'].map((key) => (
                            <div key={key} className="rounded-lg bg-white px-3 py-2.5">
                                <Skeleton active title paragraph={{ rows: 3 }} />
                            </div>
                        ))}
                    </div>
                ) : filteredDevices.length === 0 ? (
                    <div className="py-12">
                        <Empty
                            description={keyword ? '搜索无结果，请尝试调整关键词' : '暂无设备数据'}
                        />
                    </div>
                ) : (
                    <div className="flex w-full flex-col gap-2.5">
                        {groupRoots.length > 0 ? (
                            <>
                                {groupRoots.map((group) => renderGroupSection(group))}
                                {selectedGroupId === null &&
                                    renderUngroupedSection(ungroupedDevices)}
                            </>
                        ) : selectedGroupId === 'ungrouped' ? (
                            (renderUngroupedSection(ungroupedDevices) ?? (
                                <div className="py-12">
                                    <Empty description="暂无未分组设备" />
                                </div>
                            ))
                        ) : (
                            <section className="rounded-xl border border-slate-200 bg-slate-50/60 px-3 py-2.5">
                                <Flex justify="space-between" align="center" gap={8} wrap>
                                    <div className="text-[13px] font-semibold leading-5 text-slate-800">
                                        {selectedGroup?.name ?? '全部设备'}
                                    </div>
                                    {renderSectionStats(buildDeviceStats(filteredDevices))}
                                </Flex>
                                {renderDeviceCards(filteredDevices)}
                            </section>
                        )}
                    </div>
                )}
            </div>

            {form && (
                <DeviceFormModal
                    key={form.version}
                    open={form.open}
                    editing={form.editing}
                    loading={saveMutation.isPending}
                    linkOptions={linkOptions}
                    groups={groupTree}
                    onCancel={closeForm}
                    afterClose={() => setForm((current) => (current === form ? null : current))}
                    onFinish={save}
                />
            )}
            <DeviceShareDrawer resource={sharing} onClose={() => setSharing(null)} />
            {historyDevice && (
                <DeviceHistoryModal
                    key={historyDevice.id}
                    device={historyDevice}
                    onClose={() => setHistoryDevice(null)}
                />
            )}
        </PageContainer>
    );
};

export default DevicePage;
