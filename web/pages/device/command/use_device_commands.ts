import { App } from 'antd';
import { useCallback, useEffect, useState } from 'react';
import { useAuthStore } from '@/store/auth_store';
import type { Device } from '../device.types';
import { useDeviceCommand, useDeviceCommandResults } from './command.service';
import { summarizeDeviceCommandResult } from './command_result';

const EMPTY_COMMAND_IDS: string[] = [];

type SubmittedCommand =
    | { ids: string[]; state: 'pending' }
    | { ids: string[]; state: 'unknown'; warning: string; tracking: boolean };

export function useDeviceCommands(
    canQuery: boolean,
    loadDeviceDetail: (id: string) => Promise<Device.Overview>
) {
    const { message } = App.useApp();
    const token = useAuthStore((state) => state.token);
    const [commandPopoverOpen, setCommandPopoverOpen] = useState(false);
    const [commandDevice, setCommandDevice] = useState<Device.Overview | null>(null);
    const [commandFunc, setCommandFunc] = useState<Device.CommandOperation | null>(null);
    const [commandLoadingId, setCommandLoadingId] = useState<string>();
    const [submitted, setSubmitted] = useState<SubmittedCommand | null>(null);
    const submit = useDeviceCommand();
    const tracking =
        !!token && canQuery && !!submitted && (submitted.state === 'pending' || submitted.tracking);
    const { data, error } = useDeviceCommandResults(
        tracking && submitted ? submitted.ids : EMPTY_COMMAND_IDS,
        tracking
    );

    // UNKNOWN may still resolve. Losing permission or the stream stops tracking without
    // clearing the warning or allowing the same command to be sent again accidentally.
    useEffect(() => {
        if (!submitted) return;
        if (!token) {
            setSubmitted(null);
            return;
        }
        if (!canQuery || error) {
            if (tracking && error) message.error(error.message || '指令结果连接失败');
            if (submitted.state === 'pending') setSubmitted(null);
            else if (submitted.tracking) setSubmitted({ ...submitted, tracking: false });
            return;
        }
        if (!data?.complete) return;
        const unknown = data.statuses.filter((status) => status.status === 'UNKNOWN');
        if (unknown.length) {
            if (submitted.state === 'pending') {
                const summary = summarizeDeviceCommandResult({ ...data, statuses: unknown });
                setSubmitted({
                    ids: submitted.ids,
                    state: 'unknown',
                    warning: summary.message,
                    tracking: true,
                });
            }
            return;
        }
        const summary = summarizeDeviceCommandResult(data);
        if (summary.failed) message.error(summary.message);
        else message.success(summary.message);
        setSubmitted(null);
    }, [canQuery, data, error, message, submitted, token, tracking]);

    const onSubmitCommand = useCallback(
        (deviceId: string, command: Device.Command) => {
            if (submit.isPending) return;
            if (submitted?.state === 'unknown') {
                message.warning('请先核对设备状态并关闭结果未知警示，再下发新指令；勿直接重发');
                return;
            }
            submit.mutate(
                { deviceId, data: command },
                {
                    onSuccess: (accepted) => {
                        setSubmitted({ ids: accepted.command_ids, state: 'pending' });
                        setCommandPopoverOpen(false);
                    },
                }
            );
        },
        [message, submitted, submit]
    );
    const onOpenCommandPopover = useCallback(
        async (device: Device.Overview) => {
            if (!device.can_command || device.remote_control === false) return;
            setCommandLoadingId(device.id);
            try {
                const detail = await loadDeviceDetail(device.id);
                const operations = detail.commandOperations;
                if (!operations?.length) {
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
    const onCloseCommandPopover = useCallback(() => {
        setCommandPopoverOpen(false);
        setCommandDevice(null);
        setCommandFunc(null);
    }, []);

    return {
        warning: submitted?.state === 'unknown' ? submitted.warning : undefined,
        tracking,
        dismissWarning: () => setSubmitted(null),
        gridProps: {
            commandPopoverOpen,
            commandDeviceId: commandDevice?.id,
            commandDevice,
            commandFunc,
            commandLoadingId,
            commandPending: submit.isPending,
            onSubmitCommand,
            onOpenCommandPopover,
            onSelectCommandOperation: setCommandFunc,
            onCloseCommandPopover,
        },
    };
}
