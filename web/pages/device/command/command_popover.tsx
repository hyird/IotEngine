import { App, Button, Checkbox, Flex, Input, Space, Tooltip } from 'antd';
import { useCallback, useState } from 'react';
import type { Device } from '../device.types';
import { type CommandElement, validateValue } from './command_value';

interface CommandPopoverProps {
    pending: boolean;
    onSubmit: (deviceId: string, data: Device.Command) => void;
    device: Device.Overview;
    /** 服务端推送的实时在线状态；`device` 为打开弹窗时加载的详情快照。 */
    online: boolean;
    func: Device.CommandOperation;
    onClose: () => void;
}

export const CommandPopover = ({
    device,
    online,
    func,
    onClose,
    pending,
    onSubmit,
}: CommandPopoverProps) => {
    const { message } = App.useApp();
    const isSl651CompleteCommand = device.protocol_type === 'SL651';
    const isMqttCommand = device.protocol_type === 'MQTT';
    const [elements, setElements] = useState<CommandElement[]>(() =>
        (func.elements || []).map((element) => ({
            ...element,
            _key: String(element.elementId ?? element.name),
            value: element.value ?? '',
        }))
    );
    const [selectedKeys, setSelectedKeys] = useState<string[]>(() =>
        isSl651CompleteCommand
            ? (func.elements || []).map((element) => String(element.elementId ?? element.name))
            : []
    );
    const checkOnline = useCallback(() => {
        if (online) return true;
        message.warning('设备离线');
        return false;
    }, [online, message]);
    const handleSend = useCallback(() => {
        const selected = elements.filter((element) =>
            isMqttCommand
                ? element.required || element.value.trim().length > 0
                : selectedKeys.includes(element._key)
        );
        if (!selected.length) {
            message.warning('请至少选择一个要素');
            return;
        }
        for (const element of selected) {
            const error = validateValue(element);
            if (error) {
                message.error(error);
                return;
            }
        }
        if (!checkOnline()) return;
        if (pending) return;
        onSubmit(device.id, {
            ...(func.mqttMessageId ? { mqttMessageId: func.mqttMessageId } : {}),
            elements: selected.map((element) => ({
                elementId: element.elementId,
                value: element.value.trim(),
            })),
        });
    }, [
        checkOnline,
        pending,
        onSubmit,
        device.id,
        elements,
        message,
        selectedKeys,
        isMqttCommand,
        func.mqttMessageId,
    ]);
    const handlePresetClick = useCallback(
        (element: CommandElement, value: string) => {
            if (isSl651CompleteCommand || isMqttCommand) {
                setElements((current) =>
                    current.map((item) => (item._key === element._key ? { ...item, value } : item))
                );
                setSelectedKeys(elements.map((item) => item._key));
                return;
            }
            if (!checkOnline()) return;
            if (pending) return;
            onSubmit(device.id, { elements: [{ elementId: element.elementId, value }] });
        },
        [checkOnline, pending, onSubmit, device.id, elements, isSl651CompleteCommand, isMqttCommand]
    );
    if (!elements.length) return <div className="p-2 text-xs text-slate-500">暂无可下发要素</div>;
    const selectable = !isMqttCommand && !isSl651CompleteCommand;
    const allSelected = selectable && selectedKeys.length === elements.length;
    const someSelected = selectable && selectedKeys.length > 0 && !allSelected;
    const hasAnyOptions = elements.some((element) => Boolean(element.options?.length));
    const useTwoColumns = elements.length >= 6 && !hasAnyOptions;
    return (
        <div
            className={
                useTwoColumns
                    ? 'w-[440px] max-w-[calc(100vw-32px)]'
                    : hasAnyOptions
                      ? 'w-[380px] max-w-[calc(100vw-32px)]'
                      : 'w-[320px] max-w-[calc(100vw-32px)]'
            }
        >
            <Flex
                align="center"
                justify="space-between"
                gap={8}
                className="mb-1.5 border-b border-slate-100 pb-1.5"
            >
                <div className="min-w-0 truncate text-xs text-slate-700">
                    <span className="font-medium text-slate-900">{device.name}</span>
                    <span className="mx-1 text-slate-300">/</span>
                    <span className="text-slate-500">{func.name}</span>
                </div>
                {selectable && elements.length > 1 && (
                    <Checkbox
                        className="shrink-0 text-xs"
                        checked={allSelected}
                        indeterminate={someSelected}
                        onChange={(event) =>
                            setSelectedKeys(
                                event.target.checked ? elements.map((item) => item._key) : []
                            )
                        }
                    >
                        全选
                    </Checkbox>
                )}
            </Flex>
            <div
                className={`mb-2 max-h-[320px] overflow-y-auto pr-0.5 ${
                    useTwoColumns ? 'grid grid-cols-1 gap-x-3 gap-y-1 sm:grid-cols-2' : 'space-y-1'
                }`}
            >
                {elements.map((element) => {
                    const checked = selectedKeys.includes(element._key);
                    const hasOptions = !!element.options?.length;
                    const labelText = `${element.name}${element.unit ? `(${element.unit})` : ''}`;
                    return (
                        <div
                            key={element._key}
                            className="rounded px-1 py-0.5 transition-colors hover:bg-slate-50"
                        >
                            <Flex align="center" gap={6}>
                                {!isMqttCommand && (
                                    <Checkbox
                                        checked={checked}
                                        disabled={isSl651CompleteCommand}
                                        onChange={(event) =>
                                            setSelectedKeys((current) =>
                                                event.target.checked
                                                    ? [...current, element._key]
                                                    : current.filter((key) => key !== element._key)
                                            )
                                        }
                                    />
                                )}
                                <Tooltip title={labelText}>
                                    <span className="min-w-0 flex-1 truncate text-xs text-slate-700">
                                        {element.name}
                                        {isMqttCommand && (
                                            <span
                                                className={
                                                    element.required
                                                        ? 'ml-1 text-[11px] text-red-500'
                                                        : 'ml-1 text-[11px] text-slate-400'
                                                }
                                            >
                                                {element.required ? '*' : '选'}
                                            </span>
                                        )}
                                        {element.unit ? (
                                            <span className="ml-0.5 text-[11px] text-slate-400">
                                                ({element.unit})
                                            </span>
                                        ) : null}
                                    </span>
                                </Tooltip>
                                {hasOptions && (
                                    <Flex wrap justify="end" gap={4} className="shrink-0">
                                        {element.options?.map((option) => (
                                            <Button
                                                key={option.value}
                                                size="small"
                                                type="primary"
                                                ghost
                                                className="!h-6 !px-1.5 !text-xs"
                                                loading={pending}
                                                onClick={() =>
                                                    handlePresetClick(element, option.value)
                                                }
                                            >
                                                {option.label}
                                            </Button>
                                        ))}
                                    </Flex>
                                )}
                                <Input
                                    size="small"
                                    className={`${useTwoColumns || hasOptions ? '!w-[76px]' : '!w-[96px]'} shrink-0 tabular-nums`}
                                    value={element.value}
                                    placeholder={
                                        isMqttCommand && !element.required
                                            ? '选填'
                                            : hasOptions
                                              ? '输入'
                                              : ''
                                    }
                                    onChange={(event) => {
                                        const nextValue = event.target.value;
                                        setElements((current) =>
                                            current.map((item) =>
                                                item._key === element._key
                                                    ? { ...item, value: nextValue }
                                                    : item
                                            )
                                        );
                                        if (selectable && nextValue.trim().length > 0) {
                                            setSelectedKeys((current) =>
                                                current.includes(element._key)
                                                    ? current
                                                    : [...current, element._key]
                                            );
                                        }
                                    }}
                                />
                            </Flex>
                        </div>
                    );
                })}
            </div>
            <Flex
                justify="space-between"
                align="center"
                gap={8}
                className="border-t border-slate-100 pt-1.5"
            >
                <span className="text-xs text-slate-400">
                    {selectable ? `已选 ${selectedKeys.length}/${elements.length}` : ''}
                </span>
                <Space size={6}>
                    <Button size="small" onClick={onClose}>
                        取消
                    </Button>
                    <Button
                        size="small"
                        type="primary"
                        loading={pending}
                        disabled={!isMqttCommand && !selectedKeys.length}
                        onClick={handleSend}
                    >
                        下发
                    </Button>
                </Space>
            </Flex>
        </div>
    );
};
