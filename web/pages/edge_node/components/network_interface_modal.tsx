import { PlusOutlined } from '@ant-design/icons';
import {
    App,
    Button,
    Flex,
    Form,
    Input,
    InputNumber,
    Popconfirm,
    Select,
    Space,
    Switch,
    Table,
    Tag,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useLayoutEffect, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { validateForm } from '@/utils/validation';
import { networkInterfaceSchema, networkSchema } from '../edge_node.schema';
import { physicalNetworkInterfaces, useConfigureEdgeNetwork } from '../edge_node.service';
import type { Edge } from '../edge_node.types';
import {
    dhcpServerColumn,
    EDGE_ACTION_MODAL_Z_INDEX,
    type NetworkDraftItem,
    networkDraftFromReported,
} from './edge_detail_context';
import { ManagedNetworkControls } from './managed_network_controls';

export function NetworkInterfaceModal({
    open,
    node,
    onClose,
    afterClose,
}: {
    open: boolean;
    node?: Edge.Node;
    onClose: () => void;
    afterClose?: () => void;
}) {
    const { message } = App.useApp();
    const network = useConfigureEdgeNetwork();
    const [networkForm] = Form.useForm<Edge.NetworkConfig>();
    const [networkDraft, setNetworkDraft] = useState<NetworkDraftItem[]>([]);
    const [networkUplinkPreference, setNetworkUplinkPreference] =
        useState<Edge.NetworkUplinkPreference>();
    const [networkRollbackTimeoutSec, setNetworkRollbackTimeoutSec] = useState(60);
    const [editingNetwork, setEditingNetwork] = useState<NetworkDraftItem>();
    const [networkOpen, setNetworkOpen] = useState(false);
    const networkMode = Form.useWatch('mode', networkForm);
    const networkBridge = Form.useWatch('bridge', networkForm);

    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        setNetworkDraft(
            (node.networks ?? []).map((item) =>
                networkDraftFromReported(item, node.interfaces ?? [])
            )
        );
        setNetworkUplinkPreference(undefined);
        setNetworkRollbackTimeoutSec(60);
        setEditingNetwork(undefined);
        setNetworkOpen(false);
    }, [node, open]);

    const supportsDhcpServer = (node?.capability.networkConfigVersion ?? 0) >= 4;
    const reportedUplinkPreference =
        (node?.capability.networkConfigVersion ?? 0) >= 5
            ? node?.capability.managedNetwork?.uplinkPreference
            : undefined;
    const pendingUplinkPreference =
        reportedUplinkPreference && networkUplinkPreference !== reportedUplinkPreference
            ? networkUplinkPreference
            : undefined;
    const hasManualNetworkChanges = networkDraft.some((item) => item.dirty);
    const hasUplinkPreferenceChange = Boolean(pendingUplinkPreference);
    const hasNetworkChanges = hasManualNetworkChanges || hasUplinkPreferenceChange;

    const assignedNetworkDevices = new Set(
        networkDraft
            .filter(
                (item) =>
                    item.operation === 'upsert' &&
                    (item.sourceName ?? item.name) !==
                        (editingNetwork?.sourceName ?? editingNetwork?.name)
            )
            .flatMap((item) => (item.bridge ? item.bridgePorts : item.device ? [item.device] : []))
    );
    const networkInterfaces = node?.interfaces ?? [];
    const networkDeviceOptions = physicalNetworkInterfaces(networkInterfaces).map((item) => ({
        value: item.name,
        label: item.displayName ? `${item.displayName} (${item.name})` : item.name,
        disabled: assignedNetworkDevices.has(item.name),
    }));

    const showNetworkEditor = (item?: NetworkDraftItem) => {
        const interfaces = node?.interfaces ?? [];
        const occupiedDevices = new Set(
            networkDraft
                .filter((entry) => entry.operation === 'upsert')
                .flatMap((entry) =>
                    entry.bridge ? entry.bridgePorts : entry.device ? [entry.device] : []
                )
        );
        const firstDevice = physicalNetworkInterfaces(interfaces).find(
            (iface) => !occupiedDevices.has(iface.name)
        )?.name;
        networkForm.resetFields();
        networkForm.setFieldsValue(
            item
                ? {
                      operation: 'upsert',
                      name: item.name,
                      mode: item.mode,
                      device: item.device,
                      bridge: item.bridge,
                      bridgePorts: item.bridgePorts,
                      ip: item.ip,
                      prefixLength: item.prefixLength,
                      gateway: item.gateway,
                      dhcpServer: item.dhcpServer,
                  }
                : {
                      operation: 'upsert',
                      name: '',
                      mode: 'dhcp',
                      device: firstDevice,
                      bridge: false,
                      bridgePorts: [],
                      ip: '',
                      prefixLength: 0,
                      gateway: '',
                  }
        );
        setEditingNetwork(item);
        setNetworkOpen(true);
    };

    const submitNetworkDraft = () => {
        if (!node) return;
        if (hasManualNetworkChanges) {
            const activeNames = new Set<string>();
            const activeDevices = new Set<string>();
            const pendingDeleteNames = new Set<string>(
                networkDraft
                    .filter((item) => item.operation === 'delete')
                    .map((item) => item.sourceName ?? item.name)
            );
            for (const item of networkDraft) {
                if (item.operation !== 'upsert') continue;
                if (activeNames.has(item.name) || pendingDeleteNames.has(item.name)) {
                    void message.error(`逻辑接口名称「${item.name}」与现有或待删除接口冲突`);
                    return;
                }
                activeNames.add(item.name);
                const ports = item.bridge
                    ? (item.bridgePorts ?? [])
                    : item.device
                      ? [item.device]
                      : [];
                for (const port of ports) {
                    if (activeDevices.has(port)) {
                        void message.error(`物理网卡「${port}」被多个接口重复占用`);
                        return;
                    }
                    activeDevices.add(port);
                }
            }
        }
        const parsed = networkSchema.safeParse({
            interfaces: networkDraft
                .filter((item) => item.dirty)
                .map(({ original, dirty, up, sourceName, dhcpServer, ...item }) => {
                    if (item.operation === 'delete') {
                        return { ...item, name: sourceName ?? item.name };
                    }
                    const dhcpServerChanged =
                        supportsDhcpServer &&
                        dhcpServer !== undefined &&
                        dhcpServer !==
                            node.networks?.find((candidate) => candidate.name === sourceName)
                                ?.dhcpServer;
                    const config = dhcpServerChanged ? { ...item, dhcpServer } : item;
                    return sourceName && sourceName !== item.name
                        ? { ...config, previousName: sourceName }
                        : config;
                }),
            rollbackTimeoutSec: networkRollbackTimeoutSec,
            ...(pendingUplinkPreference ? { uplinkPreference: pendingUplinkPreference } : {}),
        });
        if (!parsed.success) {
            void message.error(parsed.error.issues[0]?.message ?? '网络配置校验失败');
            return;
        }
        network.mutate({ id: node.id, data: parsed.data }, { onSuccess: onClose });
    };

    const networkDraftColumns: ColumnsType<NetworkDraftItem> = [
        {
            title: '逻辑接口',
            dataIndex: 'name',
            width: 160,
            render: (name: string, item) =>
                item.sourceName && item.sourceName !== name ? `${item.sourceName} → ${name}` : name,
        },
        {
            title: '地址方式',
            dataIndex: 'mode',
            width: 100,
            render: (value: NetworkDraftItem['mode'], item) =>
                item.operation === 'delete'
                    ? '-'
                    : value === 'dhcp'
                      ? 'DHCP'
                      : value === 'static'
                        ? '静态 IPv4'
                        : '-',
        },
        {
            title: '网卡 / 网桥成员',
            render: (_, item) =>
                item.bridge ? item.bridgePorts?.join(', ') || '-' : item.device || '-',
        },
        {
            title: 'IPv4',
            render: (_, item) =>
                item.operation !== 'delete' && item.ip ? `${item.ip}/${item.prefixLength}` : '-',
        },
        ...(supportsDhcpServer
            ? [
                  {
                      ...dhcpServerColumn,
                      render: (value: boolean | undefined, item: NetworkDraftItem) =>
                          item.operation === 'delete'
                              ? '-'
                              : !item.original && value === undefined
                                ? '未设置'
                                : dhcpServerColumn.render(value),
                  },
              ]
            : []),
        {
            title: '修改状态',
            width: 100,
            render: (_, item) => {
                if (item.operation === 'delete') return <Tag color="error">待删除</Tag>;
                if (!item.original) return <Tag color="success">待新增</Tag>;
                if (item.dirty) return <Tag color="processing">待更新</Tag>;
                return <Tag>未修改</Tag>;
            },
        },
        {
            title: '操作',
            width: 140,
            render: (_, item) => (
                <Space size={4}>
                    {item.operation === 'delete' ? (
                        <Button
                            type="link"
                            size="small"
                            onClick={() => {
                                const sourceName = item.sourceName ?? item.name;
                                const original = node?.networks?.find(
                                    (candidate) => candidate.name === sourceName
                                );
                                if (!original) return;
                                setNetworkDraft((current) =>
                                    current.map((candidate) =>
                                        (candidate.sourceName ?? candidate.name) === sourceName
                                            ? networkDraftFromReported(
                                                  original,
                                                  node?.interfaces ?? []
                                              )
                                            : candidate
                                    )
                                );
                            }}
                        >
                            恢复
                        </Button>
                    ) : (
                        <>
                            <Button
                                type="link"
                                size="small"
                                disabled={hasUplinkPreferenceChange}
                                onClick={() => showNetworkEditor(item)}
                            >
                                编辑
                            </Button>
                            <Popconfirm
                                disabled={hasUplinkPreferenceChange}
                                title={`将逻辑接口 ${item.name} 标记为待删除？`}
                                description="这里只修改草稿，点击“保存并下发全部配置”后节点才会应用。"
                                onConfirm={() =>
                                    setNetworkDraft((current) =>
                                        item.original
                                            ? current.map((candidate) =>
                                                  (candidate.sourceName ?? candidate.name) ===
                                                  (item.sourceName ?? item.name)
                                                      ? {
                                                            ...candidate,
                                                            operation: 'delete',
                                                            dirty: true,
                                                        }
                                                      : candidate
                                              )
                                            : current.filter(
                                                  (candidate) =>
                                                      (candidate.sourceName ?? candidate.name) !==
                                                      item.name
                                              )
                                    )
                                }
                            >
                                <Button
                                    type="link"
                                    size="small"
                                    danger
                                    disabled={hasUplinkPreferenceChange}
                                >
                                    删除
                                </Button>
                            </Popconfirm>
                        </>
                    )}
                </Space>
            ),
        },
    ];

    return (
        <FormModal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            onCancel={() => {
                if (networkOpen) {
                    setNetworkOpen(false);
                    setEditingNetwork(undefined);
                } else {
                    onClose();
                }
            }}
            afterClose={() => {
                networkForm.resetFields();
                setNetworkDraft([]);
                setNetworkUplinkPreference(undefined);
                setNetworkOpen(false);
                setEditingNetwork(undefined);
                afterClose?.();
            }}
            onOk={() => (networkOpen ? networkForm.submit() : submitNetworkDraft())}
            okText={networkOpen ? '保存修改' : '保存并下发全部配置'}
            cancelText={networkOpen ? '返回接口列表' : '取消'}
            confirmLoading={!networkOpen && network.isPending}
            okButtonProps={{
                disabled: !networkOpen && !hasNetworkChanges,
            }}
            title={`${networkOpen ? (editingNetwork ? '编辑网络接口' : '添加网络接口') : '网络接口'}${node ? ` · ${node.name || node.imei}` : ''}`}
            forceRender
            destroyOnHidden
        >
            {networkOpen ? (
                <Form
                    form={networkForm}
                    layout="vertical"
                    onFinish={(values) => {
                        const parsed = validateForm(
                            networkForm,
                            networkInterfaceSchema,
                            values.mode === 'dhcp' && supportsDhcpServer
                                ? {
                                      ...values,
                                      dhcpServer:
                                          editingNetwork?.dhcpServer === undefined
                                              ? undefined
                                              : false,
                                  }
                                : values
                        );
                        if (!parsed) return;
                        const editingKey = editingNetwork
                            ? (editingNetwork.sourceName ?? editingNetwork.name)
                            : undefined;
                        const duplicateName = networkDraft.some(
                            (item) =>
                                (item.sourceName ?? item.name) !== editingKey &&
                                (item.name === parsed.name ||
                                    (item.operation === 'delete' &&
                                        (item.sourceName ?? item.name) === parsed.name))
                        );
                        if (duplicateName) {
                            void message.error(
                                `逻辑接口名称「${parsed.name}」已存在或正待删除，请直接编辑原接口`
                            );
                            return;
                        }
                        const requestedDevices = parsed.bridge
                            ? (parsed.bridgePorts ?? [])
                            : parsed.device
                              ? [parsed.device]
                              : [];
                        const conflictDevice = requestedDevices.find((port) =>
                            assignedNetworkDevices.has(port)
                        );
                        if (conflictDevice) {
                            void message.error(`物理网卡「${conflictDevice}」已被其他接口占用`);
                            return;
                        }
                        const draft: NetworkDraftItem = {
                            ...parsed,
                            operation: 'upsert',
                            sourceName: editingNetwork?.sourceName,
                            original: editingNetwork?.original ?? false,
                            dirty: true,
                            up: editingNetwork?.up,
                        };
                        setNetworkDraft((current) =>
                            editingNetwork
                                ? current.map((item) =>
                                      (item.sourceName ?? item.name) ===
                                      (editingNetwork.sourceName ?? editingNetwork.name)
                                          ? draft
                                          : item
                                  )
                                : [...current, draft]
                        );
                        setNetworkOpen(false);
                        setEditingNetwork(undefined);
                    }}
                >
                    <Form.Item name="operation" hidden>
                        <Input />
                    </Form.Item>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Form.Item label="逻辑接口名称" name="name" required>
                            <Input maxLength={15} placeholder="例如 lan" />
                        </Form.Item>
                        <Form.Item label="地址方式" name="mode" required>
                            <Select
                                options={[
                                    { value: 'dhcp', label: 'DHCP 客户端' },
                                    { value: 'static', label: '静态 IPv4' },
                                ]}
                                onChange={(value) => {
                                    if (value === 'dhcp') {
                                        networkForm.setFieldsValue({
                                            ip: '',
                                            prefixLength: 0,
                                            gateway: '',
                                        });
                                    }
                                }}
                            />
                        </Form.Item>
                    </div>
                    <Form.Item label="创建网桥" name="bridge" valuePropName="checked">
                        <Switch
                            onChange={(checked) =>
                                networkForm.setFieldsValue(
                                    checked ? { device: '' } : { bridgePorts: [] }
                                )
                            }
                        />
                    </Form.Item>
                    {networkBridge ? (
                        <Form.Item label="网桥成员" name="bridgePorts" required>
                            <Select
                                mode="multiple"
                                maxTagCount="responsive"
                                options={networkDeviceOptions}
                                placeholder="选择一个或多个物理网卡"
                                optionFilterProp="label"
                                showSearch
                            />
                        </Form.Item>
                    ) : (
                        <Form.Item label="物理网卡" name="device" required>
                            <Select
                                options={networkDeviceOptions}
                                placeholder="选择物理网卡"
                                optionFilterProp="label"
                                showSearch
                            />
                        </Form.Item>
                    )}
                    {networkMode === 'static' && (
                        <>
                            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                <Form.Item label="IPv4 地址" name="ip" required>
                                    <Input placeholder="192.168.1.1" />
                                </Form.Item>
                                <Form.Item label="IPv4 前缀长度" name="prefixLength" required>
                                    <InputNumber className="w-full" min={1} max={30} />
                                </Form.Item>
                            </div>
                            <Form.Item label="网关（可选）" name="gateway">
                                <Input placeholder="192.168.1.254" />
                            </Form.Item>
                            {supportsDhcpServer && (
                                <Form.Item
                                    label={dhcpServerColumn.title}
                                    name="dhcpServer"
                                    getValueProps={(value?: boolean) => ({
                                        checked: value ?? false,
                                    })}
                                >
                                    <Switch />
                                </Form.Item>
                            )}
                        </>
                    )}
                </Form>
            ) : (
                <>
                    <ManagedNetworkControls
                        reportedPreference={reportedUplinkPreference}
                        uplinkPreference={pendingUplinkPreference}
                        manualChanges={hasManualNetworkChanges}
                        disabled={network.isPending}
                        onUplinkPreferenceChange={setNetworkUplinkPreference}
                    />
                    <Flex justify="space-between" align="center" gap={12} className="mb-3">
                        <HelpTip title="全部变更一次生效；手动修改网桥时，无线 AP 由节点自动加入对应网桥。" />
                        <Space>
                            <Button
                                disabled={!hasNetworkChanges || network.isPending}
                                onClick={() => {
                                    setNetworkUplinkPreference(undefined);
                                    setNetworkDraft(
                                        (node?.networks ?? []).map((item) =>
                                            networkDraftFromReported(item, node?.interfaces ?? [])
                                        )
                                    );
                                }}
                            >
                                撤销全部修改
                            </Button>
                            <Button
                                type="primary"
                                icon={<PlusOutlined />}
                                disabled={hasUplinkPreferenceChange}
                                onClick={() => showNetworkEditor()}
                            >
                                添加接口
                            </Button>
                        </Space>
                    </Flex>
                    <Table
                        rowKey={(item) => item.sourceName ?? item.name}
                        size="small"
                        pagination={false}
                        columns={networkDraftColumns}
                        dataSource={networkDraft}
                        scroll={{ x: 'max-content' }}
                    />
                    <div className="mt-4">
                        <div className="mb-1.5 flex items-center gap-1.5 text-sm font-medium text-slate-700">
                            <span>失联自动回滚</span>
                            <HelpTip title="节点先保存并应用整套 UCI 配置；若管理链路未恢复，再还原旧配置。" />
                        </div>
                        <InputNumber
                            min={30}
                            max={300}
                            suffix="秒"
                            className="w-40"
                            value={networkRollbackTimeoutSec}
                            onChange={(value) => setNetworkRollbackTimeoutSec(value ?? 60)}
                        />
                    </div>
                </>
            )}
        </FormModal>
    );
}
