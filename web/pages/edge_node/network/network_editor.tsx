import { App, Form, type FormInstance, Input, InputNumber, Select, Switch } from 'antd';

import { validateForm } from '@/utils/validation';
import { networkInterfaceSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { type NetworkDraftItem, type networkEditorOptions, networkPorts } from './draft';
import { dhcpServerColumn } from './interfaces';

export function NetworkEditor({
    devices,
    networkForm,
    editingNetwork,
    networkDraft,
    supportsDhcpServer,
    onSave,
}: {
    devices: ReturnType<typeof networkEditorOptions>;
    networkForm: FormInstance<Edge.NetworkConfig>;
    editingNetwork?: NetworkDraftItem;
    networkDraft: NetworkDraftItem[];
    supportsDhcpServer: boolean;
    onSave: (item: NetworkDraftItem) => void;
}) {
    const { message } = App.useApp();
    const networkMode = Form.useWatch('mode', networkForm);
    const networkBridge = Form.useWatch('bridge', networkForm);
    const { assigned: assignedNetworkDevices, options: networkDeviceOptions } = devices;
    return (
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
                                  editingNetwork?.dhcpServer === undefined ? undefined : false,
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
                const requestedDevices = networkPorts(parsed);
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
                onSave(draft);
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
                        networkForm.setFieldsValue(checked ? { device: '' } : { bridgePorts: [] })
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
    );
}
