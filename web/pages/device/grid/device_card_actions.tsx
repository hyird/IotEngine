import {
    DeleteOutlined,
    EditOutlined,
    HistoryOutlined,
    SendOutlined,
    ShareAltOutlined,
} from '@ant-design/icons';
import { Button, Flex, Popover, Space, Tooltip } from 'antd';
import { useCallback, useEffect, useRef } from 'react';
import { PacketDebugPanel } from '@/components/packet_debug_panel';
import { CommandPopover } from '../command/command_popover';
import type { Device } from '../device.types';
import { useDeviceDebug } from './grid.service';

const EMPTY_COMMAND_OPERATIONS: Device.CommandOperation[] = [];
const DEVICE_CARD_ACTION_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded text-slate-500 hover:!bg-slate-100 hover:!text-slate-900';
const DEVICE_CARD_DANGER_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded hover:!bg-red-50';

function DeviceDebug({
    item,
    open,
    onOpen,
    onClose,
}: {
    item: Device.Overview;
    open: boolean;
    onOpen: () => void;
    onClose: () => void;
}) {
    const closeOnUnmount = useRef({ open, onClose });
    closeOnUnmount.current = { open, onClose };
    useEffect(
        () => () => {
            if (closeOnUnmount.current.open) closeOnUnmount.current.onClose();
        },
        []
    );
    const { packets, toggle } = useDeviceDebug(item.id, open && item.debug_enabled === true);
    return (
        <PacketDebugPanel
            scope="device"
            protocol={item.protocol_type ?? ''}
            buttonClassName={DEVICE_CARD_ACTION_BUTTON_CLASS}
            title={`设备调试 · ${item.name}`}
            enabled={item.debug_enabled === true}
            open={open}
            pending={toggle.isPending}
            loading={packets.isLoading}
            error={packets.error}
            connectionError={packets.connectionError}
            retry={packets.refetch}
            acquisitions={packets.data}
            onToggle={() => toggle.mutate(!item.debug_enabled)}
            onOpen={onOpen}
            onClose={onClose}
        />
    );
}

export interface DeviceCardActionsProps {
    device: Device.Overview;
    online: boolean;
    isDebugOpen: boolean;
    onOpenDebug: (deviceId: string) => void;
    onCloseDebug: (deviceId: string) => void;
    onHistory: (device: Device.Overview) => void;
    onShare: (device: Device.Overview) => void;
    onEdit: (device: Device.Overview) => void;
    onRemove: (device: Device.Overview) => void;
    isCommandPopoverOpen: boolean;
    activeCommandDevice: Device.Overview | null;
    activeCommandFunc: Device.CommandOperation | null;
    isCommandLoading: boolean;
    commandPending: boolean;
    onSubmitCommand: (deviceId: string, data: Device.Command) => void;
    onOpenCommandPopover: (device: Device.Overview) => void;
    onSelectCommandOperation: (operation: Device.CommandOperation) => void;
    onCloseCommandPopover: () => void;
}

export function DeviceCardActions({
    device,
    online,
    isDebugOpen,
    onOpenDebug,
    onCloseDebug,
    onHistory,
    onShare,
    onEdit,
    onRemove,
    isCommandPopoverOpen,
    activeCommandDevice,
    activeCommandFunc,
    isCommandLoading,
    commandPending,
    onSubmitCommand,
    onOpenCommandPopover,
    onSelectCommandOperation,
    onCloseCommandPopover,
}: DeviceCardActionsProps) {
    const commandOperations = activeCommandDevice?.commandOperations ?? EMPTY_COMMAND_OPERATIONS;
    const canRemoteControl = device.remote_control !== false;
    const openDebug = useCallback(() => onOpenDebug(device.id), [device.id, onOpenDebug]);
    const closeDebug = useCallback(() => onCloseDebug(device.id), [device.id, onCloseDebug]);
    return (
        <Flex align="center" justify="center" gap={6} className="w-full min-w-0">
            <Popover
                open={isCommandPopoverOpen}
                trigger="click"
                placement="bottomRight"
                content={
                    isCommandPopoverOpen && activeCommandFunc && activeCommandDevice ? (
                        <CommandPopover
                            key={activeCommandFunc.mqttMessageId ?? activeCommandFunc.name}
                            pending={commandPending}
                            onSubmit={onSubmitCommand}
                            device={activeCommandDevice}
                            online={online}
                            func={activeCommandFunc}
                            onClose={onCloseCommandPopover}
                        />
                    ) : isCommandPopoverOpen && commandOperations.length ? (
                        <Space orientation="vertical" size={4}>
                            {commandOperations.map((operation) => (
                                <Button
                                    key={operation.name}
                                    type="text"
                                    className="!h-8 !px-3"
                                    onClick={() => onSelectCommandOperation(operation)}
                                >
                                    {operation.name}
                                </Button>
                            ))}
                        </Space>
                    ) : null
                }
                onOpenChange={(open) => {
                    if (!open) onCloseCommandPopover();
                }}
            >
                <Tooltip
                    title={
                        !canRemoteControl
                            ? '该设备未开启远程控制'
                            : !device.can_command
                              ? '当前账号没有设备下发权限'
                              : online
                                ? '下发指令'
                                : '设备离线（点击后将提示）'
                    }
                >
                    <Button
                        type="text"
                        size="small"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        icon={<SendOutlined />}
                        disabled={!device.can_command || !canRemoteControl}
                        loading={isCommandLoading}
                        onClick={() => onOpenCommandPopover(device)}
                    />
                </Tooltip>
            </Popover>
            {device.can_edit && (
                <DeviceDebug
                    item={device}
                    open={isDebugOpen}
                    onOpen={openDebug}
                    onClose={closeDebug}
                />
            )}
            <Tooltip title="历史数据">
                <Button
                    type="text"
                    size="small"
                    className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                    icon={<HistoryOutlined />}
                    onClick={() => onHistory(device)}
                />
            </Tooltip>
            {device.can_share && (
                <Tooltip title="分享设备">
                    <Button
                        type="text"
                        size="small"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        icon={<ShareAltOutlined />}
                        onClick={() => onShare(device)}
                    />
                </Tooltip>
            )}
            {device.can_edit && (
                <Tooltip title="编辑设备">
                    <Button
                        type="text"
                        size="small"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        icon={<EditOutlined />}
                        onClick={() => onEdit(device)}
                    />
                </Tooltip>
            )}
            {device.can_delete && (
                <Tooltip title="删除设备">
                    <Button
                        type="text"
                        danger
                        size="small"
                        className={DEVICE_CARD_DANGER_BUTTON_CLASS}
                        icon={<DeleteOutlined />}
                        onClick={() => onRemove(device)}
                    />
                </Tooltip>
            )}
        </Flex>
    );
}
