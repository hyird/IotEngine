import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { Plus } from 'lucide-react';
import { useLayoutEffect, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { useForm } from '@/components/ui/form';
import { NumberInput } from '@/components/ui/input';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { EDGE_ACTION_MODAL_Z_INDEX } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import {
    buildNetworkRequest,
    type NetworkDraftItem,
    networkDraftFor,
    networkDraftFromReported,
    networkEditorOptions,
} from './draft';
import { dhcpServerColumn } from './interfaces';
import { ManagedNetworkControls } from './managed_network_controls';
import { useConfigureEdgeNetwork } from './network.service';
import { NetworkEditor } from './network_editor';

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
    const network = useConfigureEdgeNetwork();
    const [networkForm] = useForm<Edge.NetworkConfig>();
    const [networkDraft, setNetworkDraft] = useState<NetworkDraftItem[]>([]);
    const [networkUplinkPreference, setNetworkUplinkPreference] =
        useState<Edge.NetworkUplinkPreference>();
    const [networkRollbackTimeoutSec, setNetworkRollbackTimeoutSec] = useState(60);
    const [editor, setEditor] = useState<{
        item?: NetworkDraftItem;
        devices: ReturnType<typeof networkEditorOptions>;
    }>();
    const editingNetwork = editor?.item;
    const networkOpen = !!editor;

    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        setNetworkDraft(networkDraftFor(node));
        setNetworkUplinkPreference(undefined);
        setNetworkRollbackTimeoutSec(60);
        setEditor(undefined);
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

    const showNetworkEditor = (item?: NetworkDraftItem) => {
        const devices = networkEditorOptions(node, networkDraft, item);
        const firstDevice = item
            ? undefined
            : devices.options.find((option) => !option.disabled)?.value;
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
        setEditor({ item, devices });
    };

    const submitNetworkDraft = () => {
        if (!node) return;
        const result = buildNetworkRequest(
            node,
            networkDraft,
            networkRollbackTimeoutSec,
            pendingUplinkPreference
        );
        if (!result.data) {
            void toast.danger(result.error);
            return;
        }
        network.mutate({ id: node.id, data: result.data }, { onSuccess: onClose });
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
                if (item.operation === 'delete')
                    return <StatusChip color="error">待删除</StatusChip>;
                if (!item.original) return <StatusChip color="success">待新增</StatusChip>;
                if (item.dirty) return <StatusChip color="processing">待更新</StatusChip>;
                return <StatusChip>未修改</StatusChip>;
            },
        },
        {
            title: '操作',
            width: 140,
            render: (_, item) => (
                <div className="inline-flex items-center gap-1">
                    {item.operation === 'delete' ? (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            size="sm"
                            onPress={() => {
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
                                className="text-accent"
                                variant="ghost"
                                size="sm"
                                isDisabled={hasUplinkPreferenceChange}
                                onPress={() => showNetworkEditor(item)}
                            >
                                编辑
                            </Button>
                            <ConfirmAction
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
                                    variant="danger-soft"
                                    size="sm"
                                    isDisabled={hasUplinkPreferenceChange}
                                >
                                    删除
                                </Button>
                            </ConfirmAction>
                        </>
                    )}
                </div>
            ),
        },
    ];

    return (
        <FormModal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            onCancel={() => {
                if (networkOpen) {
                    setEditor(undefined);
                } else {
                    onClose();
                }
            }}
            afterClose={() => {
                networkForm.resetFields();
                setNetworkDraft([]);
                setNetworkUplinkPreference(undefined);
                setEditor(undefined);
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
                <NetworkEditor
                    devices={editor.devices}
                    networkForm={networkForm}
                    editingNetwork={editingNetwork}
                    networkDraft={networkDraft}
                    supportsDhcpServer={supportsDhcpServer}
                    onSave={(draft) => {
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
                        setEditor(undefined);
                    }}
                />
            ) : (
                <>
                    <ManagedNetworkControls
                        reportedPreference={reportedUplinkPreference}
                        uplinkPreference={pendingUplinkPreference}
                        manualChanges={hasManualNetworkChanges}
                        disabled={network.isPending}
                        onUplinkPreferenceChange={setNetworkUplinkPreference}
                    />
                    <div className="flex items-center justify-between gap-3 mb-3">
                        <HelpTip title="全部变更一次生效；手动修改网桥时，无线 AP 由节点自动加入对应网桥。" />
                        <div className="inline-flex items-center gap-2">
                            <Button
                                variant="outline"
                                isDisabled={!hasNetworkChanges || network.isPending}
                                onPress={() => {
                                    setNetworkUplinkPreference(undefined);
                                    setNetworkDraft(networkDraftFor(node));
                                }}
                            >
                                撤销全部修改
                            </Button>
                            <Button
                                isDisabled={hasUplinkPreferenceChange}
                                onPress={() => showNetworkEditor()}
                            >
                                <Plus size="1em" />
                                添加接口
                            </Button>
                        </div>
                    </div>
                    <DataTable
                        rowKey={(item) => item.sourceName ?? item.name}
                        size="small"
                        pagination={false}
                        columns={networkDraftColumns}
                        dataSource={networkDraft}
                        scroll={{ x: 'max-content' }}
                    />
                    <div className="mt-4">
                        <div className="mb-1.5 flex items-center gap-1.5 text-sm font-medium text-secondary">
                            <span>失联自动回滚</span>
                            <HelpTip title="节点先保存并应用整套 UCI 配置；若管理链路未恢复，再还原旧配置。" />
                        </div>
                        <NumberInput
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
