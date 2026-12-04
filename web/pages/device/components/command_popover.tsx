import { App, Button, Checkbox, Flex, Input, Space, Tooltip } from 'antd';
import { useCallback, useState } from 'react';
import type { Device } from '../device.types';

export interface CommandElement {
    required?: boolean;
    _key: string;
    elementId: string;
    name: string;
    value: string;
    unit?: string;
    options?: Device.CommandOperationElement['options'];
    dataType?: string;
    size?: number;
    encode?: string;
    length?: number;
    digits?: number;
}

export interface CommandPopoverProps {
    pending: boolean;
    onSubmit: (deviceId: string, data: Device.Command) => void;
    device: Device.Overview;
    /** 服务端推送的实时在线状态；`device` 为打开弹窗时加载的详情快照。 */
    online: boolean;
    func: Device.CommandOperation;
    onClose: () => void;
}

const INTEGER_RANGES: Record<string, [bigint, bigint]> = {
    INT8: [-128n, 127n],
    UINT8: [0n, 255n],
    INT16: [-32768n, 32767n],
    UINT16: [0n, 65535n],
    INT32: [-2147483648n, 2147483647n],
    UINT32: [0n, 4294967295n],
    INT64: [-9223372036854775808n, 9223372036854775807n],
    UINT64: [0n, 18446744073709551615n],
};
const HEX_VALUE_PATTERN = /^[0-9a-fA-F]+$/;
const INTEGER_VALUE_PATTERN = /^[+-]?\d+$/;
const DECIMAL_VALUE_PATTERN = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;

const parseBigIntStrict = (value: string): bigint | null => {
    if (!INTEGER_VALUE_PATTERN.test(value)) return null;
    try {
        return BigInt(value);
    } catch {
        return null;
    }
};

export const validateValue = (element: CommandElement): string | null => {
    const value = element.value.trim();
    if (!value) return `「${element.name}」值不能为空`;
    if (element.dataType === 'BOOL') {
        return value === '0' || value === '1'
            ? null
            : `「${element.name}」BOOL 类型只能输入 0 或 1`;
    }
    if (element.dataType) {
        if (element.dataType === 'STRING') {
            if (
                typeof element.size === 'number' &&
                element.size > 0 &&
                new TextEncoder().encode(value).byteLength > element.size
            )
                return `「${element.name}」STRING 长度不能超过 ${element.size} 字节`;
            return null;
        }
        const range = INTEGER_RANGES[element.dataType];
        if (range) {
            const parsed = parseBigIntStrict(value);
            if (parsed === null) return `「${element.name}」请输入有效整数`;
            if (parsed < range[0] || parsed > range[1])
                return `「${element.name}」${element.dataType} 范围 ${range[0]} ~ ${range[1]}`;
            return null;
        }
        const number = DECIMAL_VALUE_PATTERN.test(value) ? Number(value) : Number.NaN;
        if (!Number.isFinite(number)) return `「${element.name}」请输入有效数字`;
        if (
            (element.dataType === 'FLOAT32' || element.dataType === 'FLOAT') &&
            !Number.isFinite(Math.fround(number))
        )
            return `「${element.name}」${element.dataType} 值超出范围`;
        return null;
    }
    if (element.encode === 'BCD') {
        const number = DECIMAL_VALUE_PATTERN.test(value) ? Number(value) : Number.NaN;
        if (!Number.isFinite(number)) return `「${element.name}」BCD 编码只能输入数字`;
        if (number < 0) return `「${element.name}」BCD 编码不支持负数`;
        const digits = Math.max(0, Math.min(8, element.digits ?? 0));
        const length = Math.max(1, element.length ?? 1);
        if (Math.round(Math.abs(number) * 10 ** digits) >= 10 ** (length * 2))
            return `「${element.name}」BCD 编码长度超出 ${length} 字节`;
        return null;
    }
    if (element.encode) {
        if (!HEX_VALUE_PATTERN.test(value))
            return `「${element.name}」${element.encode} 编码只能输入十六进制字符`;
        if (
            typeof element.length === 'number' &&
            element.length > 0 &&
            value.length > element.length * 2
        )
            return `「${element.name}」${element.encode} 编码长度不能超过 ${element.length} 字节`;
        return null;
    }
    return DECIMAL_VALUE_PATTERN.test(value) && Number.isFinite(Number(value))
        ? null
        : `「${element.name}」请输入有效数字`;
};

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
