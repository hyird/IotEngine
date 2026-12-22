import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { CirclePause, CirclePlay, Pencil, RefreshCw, Send, Video } from 'lucide-react';
import { useMemo, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { LiveQueryError } from '@/components/live_query_error';
import { PageContainer } from '@/components/page_container';
import { Result } from '@/components/ui/feedback';
import { Field, Form } from '@/components/ui/form';
import { Input, SearchInput } from '@/components/ui/input';
import { Panel } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { usePermission } from '@/hooks/use_permission';
import { SessionDetailsCard } from './components/gb_channel_table';
import {
    DeviceListCard,
    displayText,
    onlineTag,
    ptzCapabilityTag,
    registrationSourceTag,
    remoteEndpoint,
} from './components/gb_device_tree';
import { Gb28181LivePlayer } from './components/gb_preview_player';
import { PtzPanel } from './components/gb_ptz_panel';
import {
    useGb28181CatalogQuery,
    useGb28181Devices,
    useGb28181Health,
    useGb28181Recording,
    useGb28181RecordingStart,
    useGb28181RecordingStop,
    useGb28181RenameChannel,
    useGb28181RenameDevice,
    usePreviewLease,
} from './gb28181.service';
import type { GB28181 } from './gb28181.types';

export {
    DeviceListCard,
    displayText,
    Gb28181LivePlayer,
    onlineTag,
    PtzPanel,
    ptzCapabilityTag,
    registrationSourceTag,
    remoteEndpoint,
    SessionDetailsCard,
};

const EMPTY_DEVICES: GB28181.Device[] = [];
type RenameTarget =
    | {
          kind: 'device';
          deviceId: string;
          reportedName: string;
      }
    | {
          kind: 'channel';
          deviceId: string;
          channelId: string;
          reportedName: string;
      };
export function Gb28181Page() {
    const canQuery = usePermission('iot:gb28181:query');
    const canControl = usePermission('iot:gb28181:control');
    const canRecord = usePermission('iot:gb28181:record');
    const [keyword, setKeyword] = useState('');
    const [selectedDeviceId, setSelectedDeviceId] = useState<string>();
    const [selectedChannelId, setSelectedChannelId] = useState<string>();
    const lease = usePreviewLease();
    const activeSession = lease.session;
    const [ptzSpeed, setPtzSpeed] = useState(80);
    const [renameTarget, setRenameTarget] = useState<RenameTarget>();
    const [renameOpen, setRenameOpen] = useState(false);
    const [renameValue, setRenameValue] = useState('');
    const healthQuery = useGb28181Health({ enabled: canQuery });
    const devicesQuery = useGb28181Devices({
        enabled: canQuery && healthQuery.data?.enabled === true,
    });
    const catalogMutation = useGb28181CatalogQuery();
    const renameDeviceMutation = useGb28181RenameDevice();
    const renameChannelMutation = useGb28181RenameChannel();
    const recordingStartMutation = useGb28181RecordingStart();
    const recordingStopMutation = useGb28181RecordingStop();
    const devices = devicesQuery.data?.items ?? EMPTY_DEVICES;
    const filteredDevices = useMemo(() => {
        const text = keyword.trim().toLowerCase();
        if (!text) return devices;
        return devices.filter((device) =>
            [
                device.id,
                device.name,
                device.manufacturer,
                device.remote_address,
                device.remote_ip,
                device.remote_port,
            ]
                .filter(Boolean)
                .some((item) => item.toLowerCase().includes(text))
        );
    }, [devices, keyword]);
    const selectedDevice = useMemo(
        () => devices.find((device) => device.id === selectedDeviceId) ?? devices[0],
        [devices, selectedDeviceId]
    );
    const channels = useMemo<GB28181.Channel[]>(() => {
        if (!selectedDevice) return [];
        if (selectedDevice.channels.length > 0) return selectedDevice.channels;
        return [
            {
                id: selectedDevice.id,
                name: selectedDevice.name || selectedDevice.id,
                reported_name: selectedDevice.reported_name || selectedDevice.name,
                custom_name: selectedDevice.custom_name,
                manufacturer: selectedDevice.manufacturer,
                online: selectedDevice.online,
                ptz_type: -1,
                ptz_capable: false,
            },
        ];
    }, [selectedDevice]);
    const selectedChannel = useMemo(
        () => channels.find((channel) => channel.id === selectedChannelId) ?? channels[0],
        [channels, selectedChannelId]
    );
    const recordingQuery = useGb28181Recording(
        activeSession?.stream_id,
        canRecord && healthQuery.data?.media_capabilities.recording === true
    );
    const isRecording = recordingQuery.data?.recording === true;
    const stats = useMemo(() => {
        const onlineDevices = devices.filter((device) => device.online).length;
        const channelCount = devices.reduce((sum, device) => sum + device.channels.length, 0);
        const onlineChannels = devices.reduce(
            (sum, device) => sum + device.channels.filter((channel) => channel.online).length,
            0
        );
        return { onlineDevices, channelCount, onlineChannels };
    }, [devices]);
    const activePtzDevice = activeSession
        ? devices.find((device) => device.id === activeSession.device_id)
        : undefined;
    const activePtzChannel = activePtzDevice?.channels.find(
        (channel) => channel.id === activeSession?.channel_id
    );
    const activeChannelSupportsPtz =
        activePtzChannel?.ptz_type === undefined ||
        activePtzChannel.ptz_type < 0 ||
        activePtzChannel.ptz_capable;
    const ptzDisabled =
        !canControl ||
        !activeSession ||
        !activePtzDevice?.online ||
        activePtzChannel?.online === false ||
        !activeChannelSupportsPtz;
    const channelOptions = channels.map((channel) => ({
        label: `${channel.name || channel.id} (${channel.id})`,
        value: channel.id,
    }));
    const refreshAll = () => {
        healthQuery.refetch();
        devicesQuery.refetch();
    };
    const openRenameDevice = (device: GB28181.Device) => {
        setRenameTarget({
            kind: 'device',
            deviceId: device.id,
            reportedName: device.reported_name || device.id,
        });
        setRenameValue(device.name || device.id);
        setRenameOpen(true);
    };
    const openRenameChannel = () => {
        if (!selectedDevice || !selectedChannel) return;
        setRenameTarget({
            kind: 'channel',
            deviceId: selectedDevice.id,
            channelId: selectedChannel.id,
            reportedName: selectedChannel.reported_name || selectedChannel.id,
        });
        setRenameValue(selectedChannel.name || selectedChannel.id);
        setRenameOpen(true);
    };
    const submitRename = () => {
        if (!renameTarget) return;
        const name = renameValue.trim();
        if (!name) {
            toast.warning('名称不能为空');
            return;
        }
        const close = () => setRenameOpen(false);
        if (renameTarget.kind === 'device') {
            renameDeviceMutation.mutate(
                { deviceId: renameTarget.deviceId, name },
                { onSuccess: close }
            );
            return;
        }
        renameChannelMutation.mutate(
            {
                deviceId: renameTarget.deviceId,
                channelId: renameTarget.channelId,
                name,
            },
            { onSuccess: close }
        );
    };
    const currentTarget = () => {
        if (!selectedDevice || !selectedChannel) {
            toast.warning('请选择在线设备和通道');
            return null;
        }
        return { deviceId: selectedDevice.id, channelId: selectedChannel.id };
    };
    const handleQueryCatalog = () => {
        if (!selectedDevice) {
            toast.warning('请选择设备');
            return;
        }
        catalogMutation.mutate(selectedDevice.id);
    };
    const handleStartPreview = () => {
        const target = currentTarget();
        if (!target) return;
        lease.start(target);
    };
    const handleStopSession = () => {
        if (!activeSession) {
            toast.warning('当前没有活动会话');
            return;
        }
        lease.stop();
    };
    const handlePtz = async (action: GB28181.PtzAction) => {
        if (action !== 'stop' && !activeSession) {
            toast.warning('请先开始实时预览');
            return;
        }
        try {
            await lease.ptz(action, ptzSpeed);
        } catch (error) {
            if (action !== 'stop') {
                toast.danger(error instanceof Error ? error.message : '云台指令发送失败');
            }
            throw error;
        }
    };
    const handlePtzPosition = async (
        position: Pick<GB28181.PtzPositionPayload, 'pan' | 'tilt' | 'zoom'>
    ) => {
        if (!activeSession) {
            toast.warning('请先开始实时预览');
            return;
        }
        try {
            await lease.ptzPosition(position);
            toast.success('云台绝对定位指令已发送');
        } catch (error) {
            toast.danger(error instanceof Error ? error.message : '云台绝对定位指令发送失败');
            throw error;
        }
    };
    const handleStartRecording = () => {
        if (!activeSession) return;
        recordingStartMutation.mutate(
            { streamId: activeSession.stream_id },
            { onSuccess: () => recordingQuery.refetch() }
        );
    };
    const handleStopRecording = () => {
        if (!activeSession) return;
        recordingStopMutation.mutate(
            { streamId: activeSession.stream_id },
            { onSuccess: () => recordingQuery.refetch() }
        );
    };
    if (!canQuery) {
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有 GB28181 查询权限，请联系管理员。"
                />
            </PageContainer>
        );
    }
    if (!healthQuery.isLoading && healthQuery.data?.enabled !== true) {
        return (
            <PageContainer>
                <Result
                    status="404"
                    title="GB28181 未启用"
                    subTitle="服务端关闭后不会提供菜单或业务接口。"
                />
            </PageContainer>
        );
    }
    const pageHeader = (
        <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="inline-flex flex-wrap items-center gap-3">
                <h2 className="text-lg font-semibold !mb-0">视频监控</h2>
                {healthQuery.data?.status === 'disabled' && <StatusChip>模块未启用</StatusChip>}
                {(healthQuery.isError || healthQuery.data?.status === 'error') && (
                    <StatusChip color="error">模块异常</StatusChip>
                )}
            </div>
            <div className="inline-flex flex-wrap items-center gap-2">
                <SearchInput
                    allowClear
                    placeholder="搜索设备、编号、厂商、地址"
                    value={keyword}
                    onChange={(event) => setKeyword(event.target.value)}
                    className="w-[280px]"
                />
                <Button variant="outline" isPending={devicesQuery.isFetching} onPress={refreshAll}>
                    <RefreshCw size="1em" />
                    刷新
                </Button>
            </div>
        </div>
    );
    return (
        <PageContainer header={pageHeader}>
            <LiveQueryError
                error={devicesQuery.error ?? devicesQuery.connectionError}
                retry={devicesQuery.refetch}
                loading={devicesQuery.isFetching}
            />
            <div className="grid min-h-0 flex-1 grid-cols-1 grid-rows-[minmax(220px,2fr)_minmax(0,3fr)] gap-4 overflow-hidden xl:grid-cols-[300px_minmax(0,1fr)] xl:grid-rows-1 2xl:grid-cols-[340px_minmax(0,1fr)]">
                <div className="min-h-0 min-w-0 overflow-hidden">
                    <DeviceListCard
                        devices={devices}
                        filteredDevices={filteredDevices}
                        selectedDevice={selectedDevice}
                        stats={stats}
                        loading={devicesQuery.isLoading}
                        canRename={canControl}
                        onSelect={(device) => {
                            setSelectedDeviceId(device.id);
                            setSelectedChannelId(undefined);
                        }}
                        onRename={openRenameDevice}
                    />
                </div>

                <div className="min-h-0 min-w-0 space-y-4 overflow-y-auto pr-1">
                    <Panel
                        size="small"
                        title={
                            <div className="inline-flex flex-wrap items-center gap-1.5">
                                <CirclePlay size="1em" />
                                <span>实时预览</span>
                                {selectedDevice && (
                                    <StatusChip>
                                        {selectedDevice.name || selectedDevice.id}
                                    </StatusChip>
                                )}
                                {ptzCapabilityTag(selectedChannel)}
                                {isRecording && <StatusChip color="red">录像中</StatusChip>}
                            </div>
                        }
                    >
                        <div className="mb-3 flex flex-wrap items-center justify-between gap-2 border-b border-separator pb-3">
                            <div className="inline-flex flex-wrap items-center gap-2">
                                <Select
                                    size="small"
                                    value={selectedChannel?.id}
                                    placeholder="选择通道"
                                    options={channelOptions}
                                    disabled={!selectedDevice}
                                    className="w-[240px] max-w-full"
                                    onChange={setSelectedChannelId}
                                />
                                <Button
                                    variant="outline"
                                    size="sm"
                                    isDisabled={!canControl || !selectedChannel}
                                    onPress={openRenameChannel}
                                >
                                    <Pencil size="1em" />
                                    编辑通道名
                                </Button>
                            </div>
                            <div className="inline-flex flex-wrap items-center gap-2">
                                <Button
                                    variant="outline"
                                    size="sm"
                                    isDisabled={!selectedDevice || !canControl}
                                    isPending={catalogMutation.isPending}
                                    onPress={handleQueryCatalog}
                                >
                                    <Send size="1em" />
                                    目录查询
                                </Button>
                                <Button
                                    size="sm"
                                    isDisabled={!canControl}
                                    isPending={lease.starting}
                                    onPress={handleStartPreview}
                                >
                                    <CirclePlay size="1em" />
                                    开始预览
                                </Button>
                                <Button
                                    variant="danger-soft"
                                    size="sm"
                                    isDisabled={!activeSession || !canControl}
                                    isPending={lease.stopping}
                                    onPress={handleStopSession}
                                >
                                    <CirclePause size="1em" />
                                    停止
                                </Button>
                                <Button
                                    variant="outline"
                                    size="sm"
                                    isDisabled={
                                        !canRecord ||
                                        !activeSession ||
                                        healthQuery.data?.media_capabilities.recording !== true ||
                                        isRecording
                                    }
                                    isPending={recordingStartMutation.isPending}
                                    onPress={handleStartRecording}
                                >
                                    开始录像
                                </Button>
                                <Button
                                    variant="outline"
                                    size="sm"
                                    isDisabled={!canRecord || !activeSession || !isRecording}
                                    isPending={recordingStopMutation.isPending}
                                    onPress={handleStopRecording}
                                >
                                    停止录像
                                </Button>
                            </div>
                        </div>
                        <div className="relative aspect-video overflow-hidden rounded bg-console">
                            {activeSession ? (
                                <Gb28181LivePlayer
                                    key={activeSession.session_id}
                                    session={activeSession}
                                />
                            ) : (
                                <div className="flex h-full flex-col items-center justify-center text-inverse/70">
                                    <Video size="1em" className="mb-3 text-5xl" />
                                    <span className="!text-inverse/80">
                                        {selectedDevice
                                            ? `${selectedDevice.name || selectedDevice.id} / ${selectedChannel?.name || selectedChannel?.id || '未选择通道'}`
                                            : '请选择设备和通道'}
                                    </span>
                                </div>
                            )}

                            {activeSession && activeChannelSupportsPtz ? (
                                <div className="absolute bottom-14 right-3 z-20">
                                    <PtzPanel
                                        speed={ptzSpeed}
                                        disabled={ptzDisabled}
                                        onSpeedChange={setPtzSpeed}
                                        onAction={handlePtz}
                                        onPosition={handlePtzPosition}
                                    />
                                </div>
                            ) : null}
                        </div>
                    </Panel>

                    <SessionDetailsCard
                        selectedDevice={selectedDevice}
                        selectedChannel={selectedChannel}
                        activeSession={activeSession}
                    />
                </div>
            </div>
            <FormModal
                title={renameTarget?.kind === 'device' ? '编辑摄像头名称' : '编辑通道名称'}
                open={renameOpen}
                okText="保存"
                cancelText="取消"
                confirmLoading={renameDeviceMutation.isPending || renameChannelMutation.isPending}
                onOk={submitRename}
                onCancel={() => setRenameOpen(false)}
                afterClose={() => setRenameTarget(undefined)}
                destroyOnHidden
            >
                <Form onFinish={submitRename}>
                    <Field
                        label="名称"
                        required
                        extra={`设备上报名称：${renameTarget?.reportedName || '--'}`}
                    >
                        <Input
                            autoFocus
                            maxLength={255}
                            showCount
                            value={renameValue}
                            placeholder="请输入名称"
                            onChange={(event) => setRenameValue(event.target.value)}
                            onPressEnter={submitRename}
                        />
                    </Field>
                </Form>
            </FormModal>
        </PageContainer>
    );
}

export default Gb28181Page;
