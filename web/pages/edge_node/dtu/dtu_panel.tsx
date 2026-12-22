import { Button } from '@heroui/react/button';
import { Plus } from 'lucide-react';
import { useContext, useEffect, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { LiveQueryError } from '@/components/live_query_error';
import { Switch } from '@/components/ui/choice';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { EmptyState, Notice } from '@/components/ui/feedback';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput, TextArea } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { usePermissions } from '@/hooks/use_permission';
import { createUuid } from '@/utils/uuid';
import { validateForm } from '@/utils/validation';
import {
    EDGE_ACTION_MODAL_Z_INDEX,
    EdgeDetailTableStickyContext,
} from '../detail/edge_detail_context';
import { dtuAsciiPacketSchema, dtuChannelSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { useDtuChannels, useDtuDelete, useDtuSave } from './dtu.service';

function dtuTraceHex(payload = '') {
    try {
        return Array.from(atob(payload), (byte) => byte.charCodeAt(0).toString(16).padStart(2, '0'))
            .join(' ')
            .toUpperCase();
    } catch {
        return '';
    }
}

function DtuPacketInput({
    value = '',
    onChange,
    id,
}: {
    value?: string;
    onChange?: (value: string) => void;
    id?: string;
}) {
    const [format, setFormat] = useState<'hex' | 'ascii'>('hex');
    const [error, setError] = useState('');
    const bytes = value.match(/.{2}/g) ?? [];
    const asciiAvailable =
        /^(?:[0-9a-fA-F]{2})*$/.test(value) &&
        bytes.every((byte) => Number.parseInt(byte, 16) <= 127);
    const currentFormat = format === 'ascii' && asciiAvailable ? 'ascii' : 'hex';
    return (
        <div className="flex flex-col gap-1.5">
            <div className="grid grid-cols-1 gap-2 sm:grid-cols-[100px_minmax(0,1fr)]">
                <Select<'hex' | 'ascii'>
                    className="w-full"
                    value={currentFormat}
                    options={[
                        { value: 'hex', label: 'HEX' },
                        { value: 'ascii', label: 'ASCII', disabled: !asciiAvailable },
                    ]}
                    onChange={(next) => {
                        setFormat(next);
                        setError('');
                    }}
                />
                <TextArea
                    id={id}
                    rows={2}
                    placeholder={
                        currentFormat === 'hex'
                            ? '十六进制字节，例如 01020304（留空不启用）'
                            : 'ASCII 文本（留空不启用）'
                    }
                    maxLength={currentFormat === 'ascii' ? 256 : 512}
                    status={error ? 'error' : undefined}
                    value={
                        currentFormat === 'ascii'
                            ? bytes
                                  .map((byte) => String.fromCharCode(Number.parseInt(byte, 16)))
                                  .join('')
                            : value
                    }
                    onChange={(event) => {
                        if (currentFormat === 'hex') {
                            setError('');
                            onChange?.(event.target.value);
                            return;
                        }
                        const parsed = dtuAsciiPacketSchema.safeParse(event.target.value);
                        if (!parsed.success) {
                            setError(parsed.error.issues[0]?.message ?? 'ASCII 内容无效');
                            return;
                        }
                        setError('');
                        onChange?.(parsed.data);
                    }}
                />
            </div>
            {error && <span className="text-xs text-danger">{error}</span>}
        </div>
    );
}

export function DtuPanel({ node, enabled = true }: { node: Edge.Node; enabled?: boolean }) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { has } = usePermissions();
    const query = useDtuChannels(node.id, enabled);
    const save = useDtuSave(node.id);
    const remove = useDtuDelete(node.id);
    const [editing, setEditing] = useState(false);
    const [traceChannel, setTraceChannel] = useState<string>();
    const [traceOpen, setTraceOpen] = useState(false);
    const [pendingDebug, setPendingDebug] = useState<{
        channelId: string;
        value: boolean;
    } | null>(null);
    const [form] = useForm<Edge.DtuChannel>();
    const mode = useWatch('southMode', form);
    const canWrite = has('iot:edge:config') && query.data?.supported;
    const channels = query.data?.channels ?? [];
    const selected = channels.find((item) => item.channelId === traceChannel);
    const displayedDebugEnabled =
        pendingDebug && selected && pendingDebug.channelId === selected.channelId
            ? pendingDebug.value
            : (selected?.debugEnabled ?? false);
    useEffect(() => {
        if (
            pendingDebug &&
            selected &&
            pendingDebug.channelId === selected.channelId &&
            (selected.debugEnabled ?? false) === pendingDebug.value
        ) {
            setPendingDebug(null);
        }
    }, [pendingDebug, selected]);
    const edit = (channel?: Edge.DtuChannel) => {
        form.resetFields();
        form.setFieldsValue(
            channel ?? {
                channelId: createUuid(),
                name: '',
                enabled: true,
                southMode: 'tcp_server',
                southHost: '0.0.0.0',
                southPort: 5000,
                northHost: '',
                northPort: 9000,
                serialPath: node.serialPorts?.[0]?.path,
                baudRate: 9600,
                dataBits: 8,
                stopBits: 1,
                parity: 'none',
                rs485: node.serialPorts?.[0]?.rs485 ?? false,
                maxClients: 8,
                queueBytes: 32768,
                serialFrameMs: 20,
                uplinkOnly: false,
                registrationHex: '',
                heartbeatHex: '',
                heartbeatIntervalSec: 0,
                debugEnabled: false,
            }
        );
        setEditing(true);
    };
    const states: Record<string, string> = {
        connected: '已连接',
        connecting: '连接中',
        reconnecting: '等待重连',
        listening: '监听中',
    };
    const columns: ColumnsType<Edge.DtuChannel> = [
        {
            title: '通道',
            dataIndex: 'name',
            width: 150,
            render: (name, row) => (
                <div className="inline-flex items-center gap-2">
                    <span>{name}</span>
                    {!row.enabled && <StatusChip>停用</StatusChip>}
                </div>
            ),
        },
        {
            title: '南向设备',
            width: 210,
            render: (_, row) => (
                <div>
                    <div>
                        {row.southMode === 'serial'
                            ? `${row.serialPath} · ${row.baudRate ?? 9600} · ${row.dataBits ?? 8}${row.parity === 'even' ? 'E' : row.parity === 'odd' ? 'O' : 'N'}${row.stopBits ?? 1}`
                            : `${row.southMode === 'tcp_server' ? 'TCP Server' : 'TCP Client'} ${row.southHost}:${row.southPort}`}
                    </div>
                    <span className="text-xs text-muted">
                        {row.enabled
                            ? (states[row.status?.southState ?? ''] ?? '等待应用')
                            : '已停用'}{' '}
                        · {row.status?.clientCount ?? 0} 个连接
                    </span>
                </div>
            ),
        },
        {
            title: '北向 TCP 服务器',
            width: 190,
            render: (_, row) => (
                <div>
                    {row.northHost}:{row.northPort}
                    <div className="text-xs text-muted">
                        {row.enabled
                            ? (states[row.status?.northState ?? ''] ?? '等待应用')
                            : '已停用'}
                    </div>
                </div>
            ),
        },
        {
            title: '转发字节',
            width: 160,
            render: (_, row) => (
                <div>
                    上行 {row.status?.upstreamBytes ?? 0}
                    <br />
                    下行 {row.status?.downstreamBytes ?? 0}
                    <div className="text-xs text-muted">缓冲 {row.status?.queuedBytes ?? 0} B</div>
                </div>
            ),
        },
        {
            title: '操作',
            width: 210,
            fixed: 'right',
            render: (_, row) => (
                <div className="inline-flex items-center">
                    <Button
                        className="text-accent"
                        variant="ghost"
                        isDisabled={!canWrite}
                        onPress={() => edit(row)}
                    >
                        配置
                    </Button>
                    <Button
                        className="text-accent"
                        variant="ghost"
                        onPress={() => {
                            setTraceChannel(row.channelId);
                            setTraceOpen(true);
                        }}
                    >
                        调试
                    </Button>
                    <ConfirmAction
                        title="删除此透传通道？"
                        onConfirm={() => remove.mutateAsync(row.channelId)}
                    >
                        <Button variant="danger-soft" isDisabled={!canWrite}>
                            删除
                        </Button>
                    </ConfirmAction>
                </div>
            ),
        },
    ];
    return (
        <div className="flex min-h-0 flex-col gap-3">
            <LiveQueryError
                error={query.error ?? query.connectionError}
                retry={query.refetch}
                loading={query.isFetching}
            />
            {query.data && !query.data.supported && (
                <Notice type="warning" title="当前固件未声明 DTU 能力，请升级支持透传的固件" />
            )}
            <div className="flex items-center justify-end">
                <div className="inline-flex items-center gap-2">
                    <Button variant="outline" onPress={() => void query.refetch()}>
                        刷新
                    </Button>
                    <Button isDisabled={!canWrite || channels.length >= 8} onPress={() => edit()}>
                        <Plus size="1em" />
                        新增通道
                    </Button>
                </div>
            </div>
            <DataTable
                rowKey="channelId"
                size="small"
                loading={query.isLoading}
                dataSource={channels}
                columns={columns}
                pagination={false}
                sticky={detailTableSticky}
                scroll={{ x: 'max-content' }}
            />
            <FormModal
                title="透传通道配置"
                open={editing}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                onCancel={() => setEditing(false)}
                afterClose={() => form.resetFields()}
                confirmLoading={save.isPending}
                onOk={async () => {
                    const value = validateForm(form, dtuChannelSchema, form.getFieldsValue(true));
                    if (!value) return;
                    await save.mutateAsync(value);
                    setEditing(false);
                }}
            >
                <Form form={form}>
                    <Field name="channelId" hidden>
                        <Input />
                    </Field>
                    <SectionDivider plain className="!mt-0 !mb-4">
                        基础与南向连接
                    </SectionDivider>
                    <Field name="name" label="通道名称" required>
                        <Input maxLength={100} />
                    </Field>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Field name="enabled" label="启用透传" valuePropName="checked">
                            <Switch />
                        </Field>
                        <Field name="southMode" label="南向连接">
                            <Select
                                options={[
                                    { value: 'serial', label: '串口' },
                                    { value: 'tcp_client', label: 'TCP Client（连接设备）' },
                                    { value: 'tcp_server', label: 'TCP Server（设备接入）' },
                                ]}
                            />
                        </Field>
                    </div>
                    {mode === 'serial' ? (
                        <>
                            <Field name="serialPath" label="独占串口" required>
                                <Select
                                    options={node.serialPorts?.map((port) => ({
                                        value: port.path,
                                        label: `${port.displayName || port.path} (${port.path})`,
                                    }))}
                                />
                            </Field>
                            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                <Field name="baudRate" label="波特率">
                                    <Select
                                        options={[
                                            300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 57600,
                                            115200, 230400,
                                        ].map((value) => ({ value, label: String(value) }))}
                                    />
                                </Field>
                                <Field name="dataBits" label="数据位">
                                    <Select
                                        options={[5, 6, 7, 8].map((value) => ({
                                            value,
                                            label: String(value),
                                        }))}
                                    />
                                </Field>
                                <Field name="parity" label="校验">
                                    <Select
                                        options={[
                                            { value: 'none', label: '无 (N)' },
                                            { value: 'even', label: '偶校验 (E)' },
                                            { value: 'odd', label: '奇校验 (O)' },
                                        ]}
                                    />
                                </Field>
                                <Field name="stopBits" label="停止位">
                                    <Select
                                        options={[
                                            { value: 1, label: '1' },
                                            { value: 2, label: '2' },
                                        ]}
                                    />
                                </Field>
                                <Field name="rs485" label="RS485" valuePropName="checked">
                                    <Switch />
                                </Field>
                                <Field name="serialFrameMs" label="空闲组帧间隔">
                                    <NumberInput
                                        min={0}
                                        max={1000}
                                        suffix="ms"
                                        className="w-full"
                                    />
                                </Field>
                            </div>
                        </>
                    ) : (
                        <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                            <Field
                                name="southHost"
                                label={mode === 'tcp_server' ? '监听地址' : '设备地址'}
                                required
                            >
                                <Input />
                            </Field>
                            <Field name="southPort" label="南向端口" required>
                                <NumberInput min={1} max={65535} className="w-full" />
                            </Field>
                        </div>
                    )}
                    <SectionDivider plain className="!my-4">
                        北向服务与缓冲
                    </SectionDivider>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Field name="northHost" label="北向 TCP 服务器" required>
                            <Input placeholder="域名或 IP" />
                        </Field>
                        <Field name="northPort" label="北向端口" required>
                            <NumberInput min={1} max={65535} className="w-full" />
                        </Field>
                    </div>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        {mode === 'tcp_server' && (
                            <Field name="maxClients" label="TCP Server 客户端上限">
                                <NumberInput min={1} max={16} className="w-full" />
                            </Field>
                        )}
                        <Field name="queueBytes" label="单向缓冲大小">
                            <NumberInput
                                min={4096}
                                max={65536}
                                step={4096}
                                suffix="字节"
                                className="w-full"
                            />
                        </Field>
                    </div>
                    <SectionDivider plain className="!my-4">
                        注册包、心跳与调试
                    </SectionDivider>
                    <Field name="registrationHex" label="注册包">
                        <DtuPacketInput />
                    </Field>
                    <Field name="heartbeatHex" label="心跳包">
                        <DtuPacketInput />
                    </Field>
                    <Field name="heartbeatIntervalSec" label="心跳间隔（0 关闭）">
                        <NumberInput min={0} max={86400} suffix="秒" className="w-full" />
                    </Field>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Field name="uplinkOnly" label="仅上行" valuePropName="checked">
                            <Switch />
                        </Field>
                        <Field name="debugEnabled" label="独立透传调试" valuePropName="checked">
                            <Switch />
                        </Field>
                    </div>
                </Form>
            </FormModal>
            <FormModal
                title={`透传调试 · ${selected?.name ?? ''}`}
                open={traceOpen}
                zIndex={EDGE_ACTION_MODAL_Z_INDEX}
                onCancel={() => setTraceOpen(false)}
                afterClose={() => {
                    setTraceChannel(undefined);
                    setPendingDebug(null);
                }}
                footer={
                    <Button variant="outline" onPress={() => setTraceOpen(false)}>
                        关闭窗口
                    </Button>
                }
            >
                {selected && (
                    <div className="flex flex-col gap-4 w-full">
                        <div className="flex justify-between">
                            <span>透传调试</span>
                            <Switch
                                aria-label="透传调试"
                                checked={displayedDebugEnabled}
                                disabled={!canWrite}
                                loading={save.isPending}
                                onChange={(debugEnabled) => {
                                    setPendingDebug({
                                        channelId: selected.channelId,
                                        value: debugEnabled,
                                    });
                                    save.mutate(
                                        { ...selected, debugEnabled },
                                        { onError: () => setPendingDebug(null) }
                                    );
                                }}
                            />
                        </div>
                        {selected.status?.error && (
                            <Notice type="warning" title={selected.status.error} />
                        )}
                        <span className="text-xs text-muted">
                            省略的调试事件：{selected.status?.omittedTraces ?? 0}
                        </span>
                        {selected.debugEnabled ? (
                            (selected.status?.traces ?? []).map((trace) => (
                                <div
                                    key={`${trace.monotonicMs}-${trace.sequence}`}
                                    className="rounded border border-separator p-3"
                                >
                                    <div className="inline-flex items-center gap-2">
                                        <StatusChip>{trace.direction}</StatusChip>
                                        <span>客户端 {trace.clientSlot ?? 0}</span>
                                        <span>{trace.totalBytes ?? 0} B</span>
                                    </div>
                                    <pre className="mt-2 whitespace-pre-wrap break-all text-xs">
                                        {dtuTraceHex(trace.payload)}
                                    </pre>
                                </div>
                            ))
                        ) : (
                            <EmptyState description="透传调试已关闭" />
                        )}
                    </div>
                )}
            </FormModal>
        </div>
    );
}
