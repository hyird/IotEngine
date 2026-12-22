import {
    App,
    Button,
    Form,
    Input,
    InputNumber,
    Pagination,
    Result,
    Select,
    Space,
    Table,
    Tag,
    Tooltip,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useEffect, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { LiveQueryError } from '@/components/live_query_error';
import { PacketDebugPanel } from '@/components/packet_debug_panel';
import { PageContainer } from '@/components/page_container';
import { StatusTag } from '@/components/status_tag';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { usePermissions } from '@/hooks/use_permission';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import { LinkTargets } from './components/link_targets';
import { useLinkEditor } from './hooks/use_link_editor';
import {
    useLinkDebug,
    useLinkDelete,
    useLinkEnums,
    useLinkList,
    usePublicIp,
} from './link.service';
import type { Link } from './link.types';
import type { LinkFormValues } from './logic/link_form';

function LinkDebug({
    item,
    open,
    onOpen,
    onClose,
}: {
    item: Link.Item;
    open: boolean;
    onOpen: () => void;
    onClose: () => void;
}) {
    const { packets, toggle } = useLinkDebug(item.id, open && item.debug_enabled === true);
    const onCloseRef = useRef(onClose);
    onCloseRef.current = onClose;
    useEffect(() => {
        if (!open) return;
        return () => onCloseRef.current();
    }, [open]);
    return (
        <PacketDebugPanel
            scope="link"
            protocol={item.protocol}
            title={`链路调试 · ${item.name}`}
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

const { Search } = Input;
const tooltipStyles = {
    root: { maxWidth: 'min(480px, calc(100vw - 32px))' },
    container: {
        maxHeight: 'min(320px, calc(100dvh - 32px))',
        overflow: 'auto',
        scrollbarWidth: 'none',
        overscrollBehavior: 'contain',
        whiteSpace: 'normal',
        overflowWrap: 'anywhere',
    },
} as const;
const connectionLabels: Record<
    Link.Connection,
    {
        color: string;
        text: string;
    }
> = {
    stopped: { color: 'default', text: '已停止' },
    listening: { color: 'processing', text: '监听中' },
    connected: { color: 'success', text: '已连接' },
    partial: { color: 'warning', text: '部分连接' },
    connecting: { color: 'warning', text: '连接中' },
    reconnecting: { color: 'warning', text: '重连中' },
    error: { color: 'error', text: '错误' },
};

export function IotLinkPage() {
    const [keyword, setKeyword] = useState('');
    const [debugLinkId, setDebugLinkId] = useState<string>();
    const [pagination, setPagination] = useState({ page: 1, pageSize: 10 });
    const { modal } = App.useApp();
    const { has } = usePermissions();
    const { containerRef: tableAreaRef, scrollY: tableScrollY } = useTableScrollY();
    const canQuery = has('iot:link:query');
    const canAdd = has('iot:link:add');
    const canEdit = has('iot:link:edit');
    const canDelete = has('iot:link:delete');
    const doSearch = (value: string) => {
        setKeyword(value);
        setPagination((current) => ({ ...current, page: 1 }));
    };
    const { run: debouncedSearch } = useDebounceFn(doSearch, 300);
    const { data: linkEnums } = useLinkEnums({ enabled: canQuery });
    const { data: publicIp } = usePublicIp({ enabled: canQuery });
    const listParams = { ...pagination, keyword: keyword || undefined };
    const { data, isLoading, error, connectionError, refetch, isFetching } = useLinkList(
        listParams,
        { enabled: canQuery }
    );
    useEffect(() => {
        if (data && debugLinkId && !data.list.some((item) => item.id === debugLinkId))
            setDebugLinkId(undefined);
    }, [data, debugLinkId]);
    const editor = useLinkEditor(linkEnums);
    const remove = useLinkDelete();
    const onDelete = (record: Link.Item) =>
        modal.confirm({
            title: `确认删除链路「${record.name}」吗？`,
            content: '删除后该链路下的所有设备将无法通信。此操作不可撤销。',
            okText: '确定删除',
            okButtonProps: { danger: true },
            onOk: () => remove.mutate(record.id),
        });
    if (!canQuery)
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询链路列表的权限，请联系管理员"
                />
            </PageContainer>
        );
    const columns: ColumnsType<Link.Item> = [
        { title: '链路名称', dataIndex: 'name' },
        {
            title: '模式',
            key: 'mode',
            render: (_, record) =>
                record.endpoint.transport === 'serial' ? '串口' : record.endpoint.mode,
        },
        { title: '协议', dataIndex: 'protocol' },
        {
            title: '监听 / 目标地址',
            key: 'endpoint',
            render: (_, record) =>
                record.execution === 'edge' ? (
                    record.endpoint.transport === 'serial' ? (
                        `${record.endpoint.interface} · ${record.endpoint.baud_rate ?? 9600} · ${record.endpoint.data_bits ?? 8}${record.endpoint.parity === 'even' ? 'E' : record.endpoint.parity === 'odd' ? 'O' : 'N'}${record.endpoint.stop_bits ?? 1}`
                    ) : (
                        `${record.endpoint.interface} · ${record.endpoint.ip}:${record.endpoint.port}`
                    )
                ) : record.endpoint.mode === 'TCP Server' ? (
                    `${record.endpoint.ip}:${record.endpoint.port}`
                ) : (
                    <Tooltip
                        styles={tooltipStyles}
                        title={record.endpoint.targets.map((target) => (
                            <div key={target.id}>
                                {target.name}: {target.ip}:{target.port}
                            </div>
                        ))}
                    >
                        <Tag color="blue">{record.endpoint.targets.length} 个目标</Tag>
                    </Tooltip>
                ),
        },
        {
            title: '启用',
            dataIndex: 'status',
            render: (value: Link.Status) => <StatusTag status={value} />,
        },
        {
            title: '连接状态',
            key: 'conn_status',
            render: (_, record) => {
                if (record.execution === 'edge') return <Tag>由设备配置</Tag>;
                const runtime = record.runtime;
                const state = runtime?.state ?? 'stopped';
                const display = connectionLabels[state] ?? connectionLabels.stopped;
                if (record.endpoint.mode === 'TCP Server' && state === 'listening') {
                    const clientCount = (
                        <Tag color="blue" className={runtime?.clientCount ? 'cursor-pointer' : ''}>
                            {runtime?.clientCount ?? 0} 客户端
                        </Tag>
                    );
                    return (
                        <Space size={4}>
                            <Tag color={display.color}>{display.text}</Tag>
                            {runtime?.clientCount ? (
                                <Tooltip
                                    styles={tooltipStyles}
                                    title={
                                        <div>
                                            <div className="mb-1 font-medium">已连接客户端：</div>
                                            {runtime.clients?.map((endpoint) => (
                                                <div key={endpoint}>{endpoint}</div>
                                            ))}
                                        </div>
                                    }
                                >
                                    {clientCount}
                                </Tooltip>
                            ) : (
                                clientCount
                            )}
                        </Space>
                    );
                }
                if (record.endpoint.mode === 'TCP Client') {
                    const enabledTargets = record.endpoint.targets.filter(
                        (target) => target.status === 'enabled'
                    );
                    return (
                        <Space size={4}>
                            <Tooltip
                                styles={tooltipStyles}
                                title={enabledTargets.map((target) => (
                                    <div key={target.id}>
                                        {target.name}（{target.ip}:{target.port}）：
                                        {connectionLabels[target.runtime?.state ?? 'stopped'].text}
                                        {target.runtime?.error ? `（${target.runtime.error}）` : ''}
                                        {target.runtime?.lastActivityAt
                                            ? `，最后活动 ${formatDateTime(target.runtime.lastActivityAt)}`
                                            : ''}
                                    </div>
                                ))}
                            >
                                <Tag color={display.color}>{display.text}</Tag>
                            </Tooltip>
                            <Tag color="blue">
                                {runtime?.clientCount ?? 0}/{enabledTargets.length} 服务端
                            </Tag>
                        </Space>
                    );
                }
                return <Tag color={display.color}>{display.text}</Tag>;
            },
        },
        {
            title: '创建时间',
            dataIndex: 'created_at',
            width: 180,
            render: (value: string) => formatDateTime(value),
        },
        {
            title: '操作',
            key: 'actions',
            width: 180,
            fixed: 'right',
            render: (_, record) => (
                <Space>
                    {canEdit && (
                        <LinkDebug
                            item={record}
                            open={debugLinkId === record.id}
                            onOpen={() => setDebugLinkId(record.id)}
                            onClose={() => setDebugLinkId(undefined)}
                        />
                    )}
                    {canEdit && record.execution !== 'edge' && (
                        <Button type="link" onClick={() => editor.show(record)}>
                            编辑
                        </Button>
                    )}
                    {canDelete && record.execution !== 'edge' && (
                        <Button type="link" danger onClick={() => onDelete(record)}>
                            删除
                        </Button>
                    )}
                </Space>
            ),
        },
    ];
    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-2">
                    <Space wrap>
                        <h3 className="m-0 text-base font-medium">链路管理</h3>
                        {publicIp?.ip ? <Tag color="blue">公网 IP: {publicIp.ip}</Tag> : null}
                    </Space>
                    <Space wrap>
                        <Search
                            allowClear
                            className="w-60 max-w-full"
                            placeholder="链路名称 / IP地址"
                            onChange={(event) => debouncedSearch(event.target.value)}
                            onSearch={doSearch}
                        />
                        {canAdd && (
                            <Button type="primary" onClick={() => editor.show(null)}>
                                新建链路
                            </Button>
                        )}
                    </Space>
                </div>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={data?.total ?? 0}
                        showSizeChanger
                        showTotal={(total, range) => `${range[0]}-${range[1]} / 共 ${total} 条`}
                        onChange={(page, pageSize) => setPagination({ page, pageSize })}
                    />
                </div>
            }
        >
            <LiveQueryError error={error ?? connectionError} retry={refetch} loading={isFetching} />
            <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                <Table<Link.Item>
                    rowKey="id"
                    columns={columns}
                    dataSource={data?.list ?? []}
                    loading={isLoading}
                    pagination={false}
                    size="middle"
                    scroll={{ x: 'max-content', y: tableScrollY }}
                />
            </div>

            <FormModal
                open={editor.open}
                title={editor.editing ? '编辑链路' : '新建链路'}
                onCancel={editor.close}
                afterClose={editor.afterClose}
                onOk={() => editor.form.submit()}
                confirmLoading={editor.saving}
                destroyOnHidden
            >
                <Form<LinkFormValues>
                    form={editor.form}
                    layout="vertical"
                    onFinish={editor.onFinish}
                >
                    <Form.Item name="id" hidden>
                        <Input />
                    </Form.Item>
                    <Form.Item
                        label="链路名称"
                        name="name"
                        rules={[{ required: true, message: '请输入链路名称' }]}
                    >
                        <Input placeholder="链路名称" />
                    </Form.Item>
                    <Form.Item
                        label="模式"
                        name="mode"
                        rules={[{ required: true, message: '请选择模式' }]}
                        tooltip={editor.editing ? '链路创建后模式不可修改' : undefined}
                    >
                        <Select
                            disabled={Boolean(editor.editing)}
                            options={editor.modes.map((value) => ({ value, label: value }))}
                            onChange={editor.changeMode}
                        />
                    </Form.Item>
                    <Form.Item
                        label="协议"
                        name="protocol"
                        rules={[{ required: true, message: '请选择协议' }]}
                        tooltip={editor.editing ? '链路创建后协议不可修改' : undefined}
                    >
                        <Select
                            disabled={Boolean(editor.editing)}
                            options={editor.protocols.map((value) => ({ value, label: value }))}
                            onChange={editor.changeProtocol}
                        />
                    </Form.Item>
                    {
                        <Form.Item
                            noStyle
                            shouldUpdate={(previous, next) => previous.mode !== next.mode}
                        >
                            {({ getFieldValue }) =>
                                getFieldValue('mode') === 'TCP Server' ? (
                                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                        <Form.Item
                                            label="监听IP"
                                            name="ip"
                                            rules={[{ required: true, message: '请输入监听IP' }]}
                                        >
                                            <Input placeholder="0.0.0.0" disabled />
                                        </Form.Item>
                                        <Form.Item
                                            label="监听端口"
                                            name="port"
                                            rules={[
                                                { required: true, message: '请输入监听端口' },
                                                {
                                                    type: 'number',
                                                    min: 1,
                                                    max: 65535,
                                                    message: '端口范围 1-65535',
                                                },
                                            ]}
                                        >
                                            <InputNumber
                                                className="!w-full"
                                                min={1}
                                                max={65535}
                                                placeholder="如: 8080"
                                            />
                                        </Form.Item>
                                    </div>
                                ) : (
                                    <LinkTargets mqtt={editor.mqtt} newTarget={editor.newTarget} />
                                )
                            }
                        </Form.Item>
                    }
                    <Form.Item
                        label="状态"
                        name="status"
                        rules={[{ required: true, message: '请选择状态' }]}
                    >
                        <Select
                            options={[
                                { value: 'enabled', label: '启用' },
                                { value: 'disabled', label: '禁用' },
                            ]}
                        />
                    </Form.Item>
                </Form>
            </FormModal>
        </PageContainer>
    );
}

export default IotLinkPage;
