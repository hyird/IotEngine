import { Divider, Form, Radio, Select } from 'antd';
import type { DeviceFormValues } from './device_form';
import { EdgeFields } from './edge_fields';
import type { useDeviceForm } from './use_device_form';

export function ConnectionFields({
    source,
    setSource,
    nodeId,
    setNodeId,
    loadingNodes,
    nodeOptions,
    clearChannel,
    edgeTransport,
    edgeMode,
    edgeProtocol,
    node,
    linkOptions,
    channel,
}: ReturnType<typeof useDeviceForm>['connection']) {
    const form = Form.useFormInstance<DeviceFormValues>();

    return (
        <>
            <Divider
                className="col-span-full"
                style={{ margin: '8px 0 12px' }}
                titlePlacement="start"
            >
                接入配置
            </Divider>
            <Form.Item label="接入方式" className="col-span-full">
                <Radio.Group
                    aria-label="接入方式"
                    optionType="button"
                    value={source}
                    options={[
                        { value: 'collector', label: '本地链路' },
                        { value: 'edge', label: '边缘节点' },
                        { value: 'io', label: '外部 IO' },
                    ]}
                    onChange={(event) => {
                        setSource(event.target.value);
                        setNodeId(undefined);
                        if (edgeTransport === 'io') {
                            form.setFieldsValue({
                                edge_transport: 'tcp',
                                edge_mode: 'TCP Client',
                                edge_interface: undefined,
                            });
                        }
                        form.setFieldValue('externalIo', null);
                        form.setFieldValue('edge_node_id', undefined);
                        clearChannel();
                    }}
                />
            </Form.Item>
            {source !== 'collector' && (
                <Form.Item
                    name="edge_node_id"
                    label="边缘节点"
                    rules={[{ required: true, message: '请选择边缘节点' }]}
                >
                    <Select
                        aria-label="边缘节点"
                        value={nodeId}
                        showSearch
                        optionFilterProp="label"
                        placeholder="请选择边缘节点"
                        loading={loadingNodes}
                        options={nodeOptions}
                        onChange={(value) => {
                            setNodeId(value);
                            form.setFieldValue('externalIo', null);
                            form.setFieldValue('edge_interface', undefined);
                            clearChannel();
                        }}
                    />
                </Form.Item>
            )}
            {source === 'edge' && (
                <EdgeFields
                    edgeTransport={edgeTransport}
                    edgeMode={edgeMode}
                    edgeProtocol={edgeProtocol}
                    node={node}
                    clearChannel={clearChannel}
                />
            )}
            {source === 'collector' && (
                <Form.Item
                    name="link_id"
                    label="本地链路"
                    rules={[
                        {
                            required: true,
                            message: '请选择链路；没有可用链路时请先在链路管理中创建',
                        },
                    ]}
                >
                    <Select
                        showSearch
                        optionFilterProp="label"
                        placeholder="请选择链路"
                        options={linkOptions
                            .filter((link) => link.execution !== 'edge')
                            .map((c) => ({
                                value: c.id,
                                label: `${c.name} · ${c.protocol}`,
                            }))}
                        onChange={() =>
                            form.setFieldsValue({
                                protocol_config_id: undefined,
                                target_id: undefined,
                            })
                        }
                    />
                </Form.Item>
            )}
            {source === 'collector' && channel?.endpoint.mode === 'TCP Client' && (
                <Form.Item name="target_id" label="目标地址" rules={[{ required: true }]}>
                    <Select
                        options={channel.endpoint.targets.map((t) => ({
                            value: t.id,
                            label: `${t.name} · ${t.ip}:${t.port}`,
                        }))}
                    />
                </Form.Item>
            )}
        </>
    );
}
