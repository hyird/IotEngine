import { Button } from '@heroui/react/button';
import { History, Pencil, Send, Share2, Trash2 } from 'lucide-react';
import { useCallback, useEffect, useRef } from 'react';
import { PacketDebugPanel } from '@/components/packet_debug_panel';
import { Popover, Tooltip } from '@/components/ui/popover';
import { CommandPopover } from '../command/command_popover';
import type { Device } from '../device.types';
import { useDeviceDebug } from './grid.service';

const EMPTY_COMMAND_OPERATIONS: Device.CommandOperation[] = [];
const DEVICE_CARD_ACTION_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded text-muted hover:!bg-default hover:!text-foreground';
const DEVICE_CARD_DANGER_BUTTON_CLASS =
    '!flex !h-6 !w-6 items-center justify-center !rounded hover:!bg-danger-soft';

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
        <div className="flex items-center justify-center gap-1.5 w-full min-w-0">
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
                        <div className="flex flex-col gap-1">
                            {commandOperations.map((operation) => (
                                <Button
                                    key={operation.name}
                                    variant="ghost"
                                    className="!h-8 !px-3"
                                    onPress={() => onSelectCommandOperation(operation)}
                                >
                                    {operation.name}
                                </Button>
                            ))}
                        </div>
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
                        isIconOnly
                        variant="ghost"
                        size="sm"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        isDisabled={!device.can_command || !canRemoteControl}
                        isPending={isCommandLoading}
                        onPress={() => onOpenCommandPopover(device)}
                    >
                        <Send size="1em" />
                    </Button>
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
                    isIconOnly
                    variant="ghost"
                    size="sm"
                    className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                    onPress={() => onHistory(device)}
                >
                    <History size="1em" />
                </Button>
            </Tooltip>
            {device.can_share && (
                <Tooltip title="分享设备">
                    <Button
                        isIconOnly
                        variant="ghost"
                        size="sm"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        onPress={() => onShare(device)}
                    >
                        <Share2 size="1em" />
                    </Button>
                </Tooltip>
            )}
            {device.can_edit && (
                <Tooltip title="编辑设备">
                    <Button
                        isIconOnly
                        variant="ghost"
                        size="sm"
                        className={DEVICE_CARD_ACTION_BUTTON_CLASS}
                        onPress={() => onEdit(device)}
                    >
                        <Pencil size="1em" />
                    </Button>
                </Tooltip>
            )}
            {device.can_delete && (
                <Tooltip title="删除设备">
                    <Button
                        isIconOnly
                        variant="danger-soft"
                        size="sm"
                        className={DEVICE_CARD_DANGER_BUTTON_CLASS}
                        onPress={() => onRemove(device)}
                    >
                        <Trash2 size="1em" />
                    </Button>
                </Tooltip>
            )}
        </div>
    );
}
