import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { Network, Plus, RefreshCw } from 'lucide-react';
import { useCallback, useLayoutEffect, useRef, useState } from 'react';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { dialog } from '@/components/ui/dialog';
import { Notice, Result } from '@/components/ui/feedback';
import { SearchInput } from '@/components/ui/input';
import { Tooltip } from '@/components/ui/popover';
import { usePermissions } from '@/hooks/use_permission';
import { useDeviceCommands } from './command/use_device_commands';
import { useDeviceDelete, useDeviceDetailLoader } from './device.service';
import type { Device, DeviceGroup } from './device.types';
import { DeviceFormModal } from './form/device_form_modal';
import { useDeviceEditor } from './form/use_device_editor';
import { DeviceGrid } from './grid/device_grid';
import { useDeviceOverview } from './grid/use_device_overview';
import { DeviceGroupPanel } from './group/device_group_panel';
import { DeviceSections } from './group/device_sections';
import { DeviceStatistics } from './group/device_stats';
import { useDeviceGroupTreeWithCount } from './group/group.service';
import { useDeviceGroups } from './group/use_device_groups';
import { DeviceHistoryModal } from './history/device_history_modal';
import { DeviceShareDrawer } from './share/device_share_drawer';

const EMPTY_GROUP_TREE: DeviceGroup.TreeItem[] = [];

/**
 * 设备管理页面。
 */
const DevicePage = () => {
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
    const [sharing, setSharing] = useState<{
        kind: 'device' | 'group';
        id: string;
        name: string;
    } | null>(null);
    const [historyDevice, setHistoryDevice] = useState<Device.Overview | null>(null);
    const loadDeviceDetail = useDeviceDetailLoader();
    const commands = useDeviceCommands(canQuery, loadDeviceDetail);
    const { form, openCreate, openEdit, closeForm, afterClose, save, loading } = useDeviceEditor(
        canQuery,
        loadDeviceDetail
    );
    const unknownCommandWarning =
        commands.warning !== undefined ? (
            <Notice
                type="warning"
                showIcon
                closable
                title={commands.warning}
                description={
                    commands.tracking
                        ? '正在监听该指令的后续实时结果；请核对设备状态，勿直接重发。关闭此提示会停止跟踪。'
                        : '实时跟踪已停止；请核对设备状态，勿直接重发。'
                }
                onClose={commands.dismissWarning}
                className="mb-3"
            />
        ) : null;
    const scrollContainerRef = useRef<HTMLDivElement>(null);
    const {
        deviceList,
        linkOptions,
        linkById,
        handleReorderDevices,
        isLoading,
        isFetching,
        reload,
        error,
        connectionError,
        retry,
    } = useDeviceOverview(canQuery, has('iot:device:edit'));
    const {
        data: groupTree = EMPTY_GROUP_TREE,
        isLoading: isGroupTreeLoading,
        connectionError: groupsConnectionError,
        refetch: refetchGroups,
    } = useDeviceGroupTreeWithCount({ enabled: canQuery });
    const { mutateAsync: deleteDevice } = useDeviceDelete();
    const normalizedKeyword = keyword.trim().toLowerCase();
    const groups = useDeviceGroups(groupTree, deviceList, selectedGroupId, normalizedKeyword);
    const scrollScopeKey = `${selectedGroupId ?? 'all'}:${normalizedKeyword}`;
    const previousScrollScopeKeyRef = useRef(scrollScopeKey);
    useLayoutEffect(() => {
        if (previousScrollScopeKeyRef.current !== scrollScopeKey && scrollContainerRef.current) {
            scrollContainerRef.current.scrollTop = 0;
        }
        previousScrollScopeKeyRef.current = scrollScopeKey;
    }, [scrollScopeKey]);
    const applySearch = useCallback((value: string) => {
        setSearchText(value);
        setKeyword(value.trim());
    }, []);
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
    const remove = useCallback(
        (device: Device.Overview) => {
            dialog.confirm({
                title: `确认删除设备「${device.name}」吗？`,
                content: '删除后设备将停止数据采集，历史数据仍会保留。此操作不可撤销。',
                okText: '确定删除',
                okButtonProps: { danger: true },
                onOk: () => deleteDevice(device.id),
            });
        },
        [deleteDevice]
    );
    const unavailable = useCallback(() => toast.info('拓扑视图暂未开放'), []);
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
            {...commands.gridProps}
        />
    );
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
    if (error) {
        return (
            <PageContainer>
                {unknownCommandWarning}
                <Result
                    status="error"
                    title="设备数据加载失败"
                    subTitle={error.message}
                    extra={
                        <Button variant="outline" onPress={reload}>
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
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <DeviceGroupPanel
                            groups={groupTree}
                            loading={isGroupTreeLoading}
                            selectedGroupId={selectedGroupId}
                            onSelect={setSelectedGroupId}
                            canManageGroup={canManageGroup}
                            ungroupedCount={groups.ungroupedCount}
                            onShare={openGroupShare}
                        />
                        <SearchInput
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
                            <Button isIconOnly variant="outline" onPress={unavailable}>
                                <Network size="1em" />
                            </Button>
                        </Tooltip>
                        <Tooltip title="刷新">
                            <Button
                                isIconOnly
                                variant="outline"
                                onPress={reload}
                                isPending={isFetching}
                            >
                                <RefreshCw size="1em" />
                            </Button>
                        </Tooltip>
                        {canAdd && (
                            <Button onPress={openCreate}>
                                <Plus size="1em" />
                                新建设备
                            </Button>
                        )}
                    </div>
                </div>
            }
        >
            {unknownCommandWarning}
            <LiveQueryError
                error={connectionError ?? groupsConnectionError}
                retry={retry ?? refetchGroups}
                loading={isFetching}
            />
            <div
                ref={scrollContainerRef}
                className="min-h-0 flex-1 overflow-y-auto overflow-x-hidden"
            >
                <DeviceStatistics
                    stats={groups.stats}
                    protocolStatsEntries={groups.protocolStatsEntries}
                />
                <DeviceSections
                    groups={groups}
                    selectedGroupId={selectedGroupId}
                    keyword={keyword}
                    isLoading={isLoading}
                    openGroupShare={openGroupShare}
                    renderDeviceCards={renderDeviceCards}
                />
            </div>

            {form && (
                <DeviceFormModal
                    key={form.version}
                    open={form.open}
                    editing={form.editing}
                    loading={loading}
                    linkOptions={linkOptions}
                    groups={groupTree}
                    onCancel={closeForm}
                    afterClose={afterClose}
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
