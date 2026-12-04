import {
    Alert,
    ConfigProvider,
    Divider,
    Form,
    Input,
    InputNumber,
    Radio,
    Select,
    Switch,
    Table,
} from 'antd';
import { useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { JsonEditor } from '@/components/json_editor';
import {
    useEdgeConfigurationDetail,
    useEdgeSelectionList,
} from '../../edge_node/edge_node.service';
import type { Edge } from '../../edge_node/edge_node.types';
import type { Link } from '../../link/link.types';
import {
    externalIoCompatible,
    useProtocolConfigList,
    useProtocolConfigOptions,
} from '../../protocol/protocol.service';
import type { ExternalIoConfig, Protocol } from '../../protocol/protocol.types';
import { deviceParameterInputSchema, deviceParameterValues } from '../device.schema';
import type { Device, DeviceGroup, EdgeConnection } from '../device.types';

export type DeviceFormValues = Omit<Device.CreateDto, 'parameters'> & {
    parameterInputs?: Record<string, unknown>;
    parameters?: Record<string, unknown>;
} & EdgeConnection & {
        id?: string;
        edge_protocol?: Link.Protocol;
    };

const EMPTY_EDGE_NODES: Edge.Node[] = [];
const EMPTY_IO_MODELS: Protocol.Item[] = [];

export interface DeviceFormModalProps {
    open: boolean;
    editing: Device.Overview | null;
    loading: boolean;
    linkOptions: Link.Option[];
    groups: DeviceGroup.TreeItem[];
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: DeviceFormValues) => void;
}

export function DeviceFormModal({
    open,
    editing,
    loading,
    linkOptions,
    groups,
    onCancel,
    afterClose,
    onFinish,
}: DeviceFormModalProps) {
    const [form] = Form.useForm<DeviceFormValues>();
    const [source, setSource] = useState<'collector' | 'edge' | 'io'>('collector');
    const [nodeId, setNodeId] = useState<string>();
    const { data: node } = useEdgeConfigurationDetail(
        open && source !== 'collector' ? nodeId : undefined
    );
    const edgeProtocol = Form.useWatch('edge_protocol', form);
    const edgeTransport = Form.useWatch('edge_transport', form);
    const edgeMode = Form.useWatch('edge_mode', form);
    const { data: nodes = EMPTY_EDGE_NODES, isLoading: loadingNodes } = useEdgeSelectionList(
        open && source !== 'collector'
    );
    const clearChannel = () =>
        form.setFieldsValue({
            link_id: undefined,
            protocol_config_id: undefined,
            target_id: undefined,
        });
    const availableLinks = linkOptions.filter((link) => link.execution !== 'edge');
    const nodeOptions = nodes.map((item) => ({ value: item.id, label: item.name || item.imei }));
    if (editing?.edge_node_id && !nodeOptions.some((item) => item.value === editing.edge_node_id)) {
        nodeOptions.push({
            value: editing.edge_node_id,
            label: editing.edge_node_name || editing.edge_node_imei || editing.edge_node_id,
        });
    }
    const modelId = Form.useWatch('protocol_config_id', form);
    const ioValue = Form.useWatch('externalIo', { form, preserve: true });
    const { data: ioModels = EMPTY_IO_MODELS } = useProtocolConfigList(
        { protocol: 'ExternalIO' },
        { enabled: open && source !== 'collector' }
    );
    const selectedIoModelId = source === 'io' ? modelId : ioValue?.protocolConfigId;
    const ioModel = ioModels.find((item) => item.id === selectedIoModelId);
    const ioPoints = (ioModel?.config as ExternalIoConfig | undefined)?.points ?? [];
    const ioSupported =
        node?.capability.externalIo?.supported === true &&
        (source !== 'io' || node.capability.protocols?.includes('ExternalIO') === true);
    const linkId = Form.useWatch('link_id', form);
    const channel = linkOptions.find((value) => value.id === linkId);
    const protocol =
        source === 'io' ? 'ExternalIO' : source === 'edge' ? edgeProtocol : channel?.protocol;
    const linkMode = source === 'edge' ? edgeMode : channel?.endpoint.mode;
    const showHeartbeat =
        (source === 'collector' || (source === 'edge' && edgeTransport === 'tcp')) &&
        linkMode === 'TCP Server' &&
        protocol !== 'SL651';
    const showRegistration = source === 'collector' && showHeartbeat;
    const { data: models } = useProtocolConfigOptions(protocol ?? 'Modbus', {
        enabled: open && !!protocol,
    });
    const parameterDefinitions =
        models?.list.find((model) => model.id === modelId)?.parameters ??
        (modelId === editing?.protocol_config_id ? editing?.parameterDefinitions : undefined) ??
        [];
    const identityProperty =
        models?.list.find((model) => model.id === modelId)?.identityProperty ??
        (modelId === editing?.protocol_config_id ? editing?.identityProperty : undefined);
    const flatten = (
        items: DeviceGroup.TreeItem[]
    ): {
        value: string;
        label: string;
    }[] =>
        items.flatMap((item) => [
            { value: item.id, label: item.name },
            ...flatten(item.children ?? []),
        ]);
    const protocolsForConnection = (transport?: string, mode?: string): Link.Protocol[] =>
        transport === 'serial'
            ? ['Modbus', 'DLT645']
            : mode === 'TCP Server'
              ? ['Modbus', 'SL651', 'MC', 'FINS', 'DLT645']
              : ['Modbus', 'S7', 'MC', 'FINS', 'DLT645'];
    const changeConnection = (values: Partial<DeviceFormValues>) => {
        form.setFieldsValue(values);
        const transport = values.edge_transport ?? edgeTransport;
        const mode = values.edge_mode ?? edgeMode;
        if (edgeProtocol && !protocolsForConnection(transport, mode).includes(edgeProtocol)) {
            form.setFieldValue('edge_protocol', undefined);
            clearChannel();
        }
    };
    const protocolField = (
        <Form.Item name="edge_protocol" label="协议" rules={[{ required: true }]}>
            <Select
                placeholder="请选择协议"
                disabled={!edgeTransport || (edgeTransport === 'tcp' && !edgeMode)}
                options={protocolsForConnection(edgeTransport, edgeMode).map((value) => ({
                    value,
                    label: value,
                }))}
                onChange={clearChannel}
            />
        </Form.Item>
    );
    const packet = (name: 'heartbeat' | 'registration', label: string) => (
        <div className="col-span-full grid grid-cols-1 gap-x-4 sm:grid-cols-[140px_minmax(0,1fr)]">
            <Form.Item label={`${label}模式`} name={[name, 'mode']}>
                <Select
                    options={[
                        { value: 'OFF', label: '关闭' },
                        { value: 'HEX', label: 'HEX' },
                        { value: 'ASCII', label: 'ASCII' },
                    ]}
                />
            </Form.Item>
            <Form.Item noStyle dependencies={[[name, 'mode']]}>
                {({ getFieldValue }) => {
                    const mode = getFieldValue([name, 'mode']);
                    if (!mode || mode === 'OFF') return null;
                    return (
                        <Form.Item
                            label={`${label}内容`}
                            name={[name, 'content']}
                            rules={[
                                { required: true, message: `请输入${label}内容` },
                                {
                                    validator: async (_, value: string) => {
                                        if (
                                            mode === 'HEX' &&
                                            value &&
                                            !/^(?:[0-9a-f]{2})+$/i.test(value.replace(/\s/g, ''))
                                        )
                                            throw new Error(
                                                'HEX 内容必须由完整字节组成，例如 AA BB CC DD'
                                            );
                                    },
                                },
                            ]}
                            tooltip={
                                mode === 'HEX'
                                    ? '十六进制字符串，空格会自动去除'
                                    : 'ASCII 字符串，支持 \\r \\n 转义'
                            }
                        >
                            <Input placeholder={mode === 'HEX' ? 'AA BB CC DD' : 'HELLO\\r\\n'} />
                        </Form.Item>
                    );
                }}
            </Form.Item>
        </div>
    );
    const modelOptions = useMemo(() => {
        const list = (models?.list ?? []).map((m) => ({ value: m.id, label: m.name }));
        if (
            editing?.protocol_config_id &&
            editing.protocol_name &&
            !list.some((item) => item.value === editing.protocol_config_id)
        ) {
            list.push({ value: editing.protocol_config_id, label: editing.protocol_name });
        }
        return list;
    }, [editing?.protocol_config_id, editing?.protocol_name, models?.list]);
    const syncForm = useCallback(() => {
        const currentLink = linkOptions.find((link) => link.id === editing?.link_id);
        setSource(
            editing?.protocol_type === 'ExternalIO'
                ? 'io'
                : currentLink?.execution === 'edge' || editing?.edge_node_id
                  ? 'edge'
                  : 'collector'
        );
        setNodeId(currentLink?.edge_node_id ?? editing?.edge_node_id);
        form.resetFields();
        form.setFieldsValue(
            editing
                ? {
                      ...editing,
                      serial_baud_rate: editing.serial_baud_rate ?? 9600,
                      serial_data_bits: editing.serial_data_bits ?? 8,
                      serial_stop_bits: editing.serial_stop_bits ?? 1,
                      serial_parity: editing.serial_parity ?? 'none',
                      edge_protocol:
                          editing.protocol_type === 'ExternalIO'
                              ? undefined
                              : editing.protocol_type,
                      heartbeat: {
                          ...editing.heartbeat,
                          mode: editing.heartbeat?.mode ?? 'OFF',
                      },
                      registration: {
                          ...editing.registration,
                          mode: editing.registration?.mode ?? 'OFF',
                      },
                  }
                : {
                      status: 'enabled',
                      online_timeout: 300,
                      remote_control: true,
                      timezone: '+08:00',
                      slave_id: 1,
                      edge_transport: 'tcp',
                      edge_mode: 'TCP Client',
                      serial_baud_rate: 9600,
                      serial_data_bits: 8,
                      serial_stop_bits: 1,
                      serial_parity: 'none',
                      heartbeat: { mode: 'OFF' },
                      registration: { mode: 'OFF' },
                  }
        );
    }, [editing, form, linkOptions]);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        syncForm();
    }, [open, syncForm]);
    return (
        <FormModal
            open={open}
            title={editing ? '编辑设备' : '新增设备'}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={() => form.submit()}
            confirmLoading={loading}
            destroyOnHidden
        >
            <ConfigProvider
                theme={{
                    components: { Form: { itemMarginBottom: 12, verticalLabelPadding: '0 0 4px' } },
                }}
            >
                <Form
                    className="grid grid-cols-1 gap-x-4 sm:grid-cols-2"
                    form={form}
                    layout="vertical"
                    onFinish={(values) => {
                        values.externalIo = form.getFieldValue('externalIo');
                        if (source === 'collector') values.externalIo = null;
                        if (source === 'io') values.externalIo = undefined;
                        if (
                            values.externalIo &&
                            (!ioModel ||
                                !externalIoCompatible(ioModel.config as ExternalIoConfig, node))
                        ) {
                            form.setFields([
                                {
                                    name: ['externalIo', 'protocolConfigId'],
                                    errors: ['请选择与当前节点兼容的外部 IO 方案'],
                                },
                            ]);
                            return;
                        }
                        if (
                            editing &&
                            JSON.stringify(values.externalIo ?? null) ===
                                JSON.stringify(editing.externalIo ?? null) &&
                            nodeId === editing.edge_node_id &&
                            values.protocol_config_id === editing.protocol_config_id
                        ) {
                            values.externalIo = undefined;
                        }
                        if (source === 'io') {
                            if (
                                !nodeId ||
                                !ioSupported ||
                                !ioModel ||
                                !externalIoCompatible(ioModel.config as ExternalIoConfig, node)
                            ) {
                                form.setFields([
                                    {
                                        name: 'protocol_config_id',
                                        errors: ['请选择支持独立外部 IO 的节点和兼容方案'],
                                    },
                                ]);
                                return;
                            }
                            values.link_id = undefined;
                            values.target_id = undefined;
                            values.modbus_mode = undefined;
                            values.slave_id = undefined;
                            values.edge_connection = {
                                name: values.name,
                                edge_node_id: nodeId,
                                protocol: 'ExternalIO',
                                status: 'enabled',
                                endpoint: { transport: 'io' },
                            };
                        } else if (source === 'edge') {
                            if (!edgeProtocol || !nodeId) return;
                            values.link_id = undefined;
                            values.target_id = undefined;
                            values.registration = { mode: 'OFF' };
                            values.edge_connection = {
                                name: values.name,
                                edge_node_id: nodeId,
                                protocol: edgeProtocol,
                                status: 'enabled',
                                endpoint: {
                                    transport: edgeTransport === 'serial' ? 'serial' : 'tcp',
                                    interface: values.edge_interface,
                                    mode: edgeMode ?? 'TCP Client',
                                    ip: values.edge_ip ?? '',
                                    port: values.edge_port ?? 0,
                                    targets: [],
                                    baud_rate: values.serial_baud_rate,
                                    data_bits: values.serial_data_bits,
                                    stop_bits: values.serial_stop_bits,
                                    parity: values.serial_parity,
                                },
                            };
                            if (protocol === 'Modbus')
                                values.modbus_mode = edgeTransport === 'serial' ? 'RTU' : 'TCP';
                        } else values.edge_connection = undefined;
                        if (!showHeartbeat) values.heartbeat = { mode: 'OFF' };
                        if (!showRegistration) values.registration = { mode: 'OFF' };
                        for (const item of [values.heartbeat, values.registration]) {
                            if (item?.mode === 'HEX' && item.content)
                                item.content = item.content.replace(/\s/g, '');
                        }
                        if (protocol === 'SL651')
                            values.device_code = values.device_code.padStart(10, '0');
                        if (protocol === 'DLT645')
                            values.device_code = values.device_code.padStart(12, '0');
                        values.parameters = deviceParameterValues(
                            parameterDefinitions,
                            values.parameterInputs ?? {},
                            editing?.parameters
                        );
                        delete values.parameterInputs;
                        onFinish(values);
                    }}
                >
                    <Divider
                        className="col-span-full"
                        style={{ margin: '8px 0 12px' }}
                        titlePlacement="start"
                    >
                        基本信息
                    </Divider>
                    <Form.Item name="name" label="设备名称" rules={[{ required: true }]}>
                        <Input maxLength={100} />
                    </Form.Item>
                    <Form.Item
                        name="device_code"
                        label={
                            protocol === 'DLT645'
                                ? '电表地址（12 位数字）'
                                : protocol === 'MQTT'
                                  ? '管理编码'
                                  : '设备编码'
                        }
                        tooltip={
                            protocol === 'MQTT'
                                ? 'MQTT 设备识别使用下方由设备类型指定的固有属性。'
                                : undefined
                        }
                        rules={[
                            { required: true },
                            ...(protocol === 'DLT645'
                                ? [
                                      {
                                          pattern: /^\d{1,12}$/,
                                          message: '表地址须为 1 至 12 位数字，保存时补零',
                                      },
                                  ]
                                : []),
                        ]}
                    >
                        <Input maxLength={100} />
                    </Form.Item>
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
                        <>
                            <Form.Item
                                name="edge_transport"
                                label="传输方式"
                                rules={[{ required: true }]}
                            >
                                <Select
                                    options={['tcp', 'serial'].map((value) => ({
                                        value,
                                        label: value === 'tcp' ? 'TCP' : '串口',
                                    }))}
                                    onChange={(value) =>
                                        changeConnection({
                                            edge_transport: value,
                                            edge_interface: undefined,
                                            edge_mode: edgeMode ?? 'TCP Client',
                                            serial_baud_rate:
                                                form.getFieldValue('serial_baud_rate') ?? 9600,
                                            serial_data_bits:
                                                form.getFieldValue('serial_data_bits') ?? 8,
                                            serial_stop_bits:
                                                form.getFieldValue('serial_stop_bits') ?? 1,
                                            serial_parity:
                                                form.getFieldValue('serial_parity') ?? 'none',
                                        })
                                    }
                                />
                            </Form.Item>
                            <Form.Item
                                name="edge_interface"
                                label={edgeTransport === 'serial' ? '串口' : '网口'}
                                rules={[{ required: true }]}
                            >
                                <Select
                                    showSearch
                                    options={
                                        edgeTransport === 'serial'
                                            ? (node?.serialPorts ?? []).map((port) => ({
                                                  value: port.path,
                                                  label: port.path,
                                              }))
                                            : (node?.interfaces ?? [])
                                                  .filter((port) => port.ipv4)
                                                  .map((port) => ({
                                                      value: port.name,
                                                      label: `${port.name} · ${port.ipv4}`,
                                                  }))
                                    }
                                    onChange={(value) => {
                                        if (edgeMode === 'TCP Server')
                                            form.setFieldValue(
                                                'edge_ip',
                                                node?.interfaces?.find(
                                                    (port) => port.name === value
                                                )?.ipv4
                                            );
                                    }}
                                />
                            </Form.Item>
                            {edgeTransport === 'tcp' ? (
                                <>
                                    <Form.Item
                                        name="edge_mode"
                                        label="TCP 模式"
                                        rules={[{ required: true }]}
                                    >
                                        <Select
                                            options={['TCP Client', 'TCP Server'].map((value) => ({
                                                value,
                                                label: value,
                                            }))}
                                            onChange={(value) =>
                                                changeConnection({ edge_mode: value })
                                            }
                                        />
                                    </Form.Item>
                                    {protocolField}
                                    <Form.Item
                                        name="edge_ip"
                                        label={edgeMode === 'TCP Server' ? '监听 IP' : '目标 IP'}
                                        rules={[{ required: true }]}
                                    >
                                        <Input />
                                    </Form.Item>
                                    <Form.Item
                                        name="edge_port"
                                        label={edgeMode === 'TCP Server' ? '监听端口' : '目标端口'}
                                        rules={[{ required: true }]}
                                    >
                                        <InputNumber className="w-full" min={1} max={65535} />
                                    </Form.Item>
                                </>
                            ) : (
                                <>
                                    {protocolField}
                                    <Form.Item
                                        name="serial_baud_rate"
                                        label="波特率"
                                        rules={[{ required: true }]}
                                    >
                                        <InputNumber className="w-full" min={300} max={4000000} />
                                    </Form.Item>
                                    <Form.Item name="serial_data_bits" label="数据位">
                                        <Select
                                            options={[5, 6, 7, 8].map((value) => ({ value }))}
                                        />
                                    </Form.Item>
                                    <Form.Item name="serial_parity" label="校验位">
                                        <Select
                                            options={[
                                                { value: 'none', label: '无 (N)' },
                                                { value: 'even', label: '偶校验 (E)' },
                                                { value: 'odd', label: '奇校验 (O)' },
                                            ]}
                                        />
                                    </Form.Item>
                                    <Form.Item name="serial_stop_bits" label="停止位">
                                        <Select options={[1, 2].map((value) => ({ value }))} />
                                    </Form.Item>
                                </>
                            )}
                        </>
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
                                options={availableLinks.map((c) => ({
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
                    <Divider
                        className="col-span-full"
                        style={{ margin: '8px 0 12px' }}
                        titlePlacement="start"
                    >
                        采集配置
                    </Divider>
                    <Form.Item
                        name="protocol_config_id"
                        label={source === 'io' ? '外部 IO 方案' : '设备类型'}
                        rules={[{ required: true }]}
                    >
                        <Select
                            disabled={!protocol || (source === 'io' && !ioSupported)}
                            options={
                                source === 'io'
                                    ? ioModels
                                          .filter(
                                              (item) =>
                                                  item.id === modelId ||
                                                  (item.enabled &&
                                                      externalIoCompatible(
                                                          item.config as ExternalIoConfig,
                                                          node
                                                      ))
                                          )
                                          .map((item) => ({
                                              value: item.id,
                                              label: item.name,
                                              disabled:
                                                  !item.enabled ||
                                                  !externalIoCompatible(
                                                      item.config as ExternalIoConfig,
                                                      node
                                                  ),
                                          }))
                                    : modelOptions
                            }
                        />
                    </Form.Item>
                    {source !== 'collector' && nodeId && (
                        <div className="col-span-full">
                            <Divider style={{ margin: '8px 0 12px' }} titlePlacement="start">
                                外部 IO
                            </Divider>
                            {!ioSupported && (
                                <Alert
                                    className="mb-3"
                                    type="info"
                                    showIcon
                                    title={
                                        source === 'io'
                                            ? '当前节点固件尚未声明独立外部 IO 设备能力，请先升级固件。'
                                            : '当前节点固件未声明外部 IO 能力；升级后可选择外部 IO 方案。'
                                    }
                                />
                            )}
                            {source === 'edge' && (
                                <Form.Item label="外部 IO 方案">
                                    <Select
                                        allowClear
                                        disabled={!ioSupported}
                                        value={ioValue?.protocolConfigId}
                                        options={ioModels
                                            .filter(
                                                (item) =>
                                                    item.id === ioValue?.protocolConfigId ||
                                                    (item.enabled &&
                                                        externalIoCompatible(
                                                            item.config as ExternalIoConfig,
                                                            node
                                                        ))
                                            )
                                            .map((item) => ({
                                                value: item.id,
                                                label: item.name,
                                                disabled:
                                                    !item.enabled ||
                                                    !externalIoCompatible(
                                                        item.config as ExternalIoConfig,
                                                        node
                                                    ),
                                            }))}
                                        onChange={(id: string | undefined) => {
                                            const selected = ioModels.find(
                                                (item) => item.id === id
                                            );
                                            form.setFieldValue(
                                                'externalIo',
                                                selected
                                                    ? {
                                                          protocolConfigId: selected.id,
                                                      }
                                                    : null
                                            );
                                        }}
                                    />
                                </Form.Item>
                            )}
                            {selectedIoModelId &&
                                ioModel &&
                                !externalIoCompatible(ioModel.config as ExternalIoConfig, node) && (
                                    <Alert
                                        className="mb-3"
                                        type="error"
                                        showIcon
                                        title="当前方案与节点不兼容，请更换方案或节点。"
                                    />
                                )}
                            {selectedIoModelId && ioPoints.length > 0 && (
                                <Table
                                    className="mt-2 mb-3"
                                    size="small"
                                    rowKey="id"
                                    dataSource={ioPoints}
                                    pagination={false}
                                    scroll={{ x: 360 }}
                                    columns={[
                                        { title: '点位', dataIndex: 'name' },
                                        { title: '类型', dataIndex: 'kind' },
                                        {
                                            title: '方案通道',
                                            dataIndex: 'channel',
                                            render: (ch: string) => ch.toUpperCase(),
                                        },
                                    ]}
                                />
                            )}
                        </div>
                    )}
                    {protocol === 'Modbus' && (
                        <>
                            <Form.Item
                                name="slave_id"
                                label="从站地址"
                                rules={[{ required: true }]}
                            >
                                <InputNumber className="w-full" min={1} max={247} />
                            </Form.Item>
                            {source === 'collector' && (
                                <Form.Item
                                    name="modbus_mode"
                                    label="Modbus 模式"
                                    rules={[{ required: true }]}
                                >
                                    <Select
                                        options={['TCP', 'RTU'].map((value) => ({
                                            value,
                                            label: value,
                                        }))}
                                    />
                                </Form.Item>
                            )}
                        </>
                    )}
                    {(showRegistration || showHeartbeat) && (
                        <Divider
                            className="col-span-full"
                            style={{ margin: '8px 0 12px' }}
                            titlePlacement="start"
                        >
                            连接识别
                        </Divider>
                    )}
                    {showRegistration && packet('registration', '注册包')}
                    {showHeartbeat && packet('heartbeat', '心跳包')}
                    <Divider
                        className="col-span-full"
                        style={{ margin: '8px 0 12px' }}
                        titlePlacement="start"
                    >
                        运行设置
                    </Divider>
                    <Form.Item name="group_id" label="设备分组">
                        <Select allowClear options={flatten(groups)} />
                    </Form.Item>
                    <Form.Item name="status" label="状态">
                        <Select
                            options={[
                                { value: 'enabled', label: '启用' },
                                { value: 'disabled', label: '停用' },
                            ]}
                        />
                    </Form.Item>
                    <Form.Item name="online_timeout" label="离线超时">
                        <InputNumber className="w-full" min={1} max={86400} suffix="秒" />
                    </Form.Item>
                    <Form.Item name="timezone" label="设备时区">
                        <Select
                            showSearch
                            options={Array.from({ length: 105 }, (_, index) => {
                                const minutes = index * 15 - 720;
                                const value = `${minutes >= 0 ? '+' : '-'}${String(Math.floor(Math.abs(minutes) / 60)).padStart(2, '0')}:${String(Math.abs(minutes) % 60).padStart(2, '0')}`;
                                return { value, label: `UTC${value}` };
                            })}
                        />
                    </Form.Item>
                    <Form.Item name="remote_control" label="允许远控" valuePropName="checked">
                        <Switch />
                    </Form.Item>
                    <Divider
                        className="col-span-full"
                        style={{ margin: '8px 0 12px' }}
                        titlePlacement="start"
                    >
                        固有属性
                    </Divider>
                    {!parameterDefinitions.length && (
                        <p className="col-span-full text-sm text-slate-500">
                            该设备类型尚未定义固有属性，可在协议配置的设备属性中添加。
                        </p>
                    )}
                    {parameterDefinitions.map((parameter) => {
                        const value = editing?.parameters?.[parameter.name];
                        const initialValue =
                            parameter.dataType === 'JSON'
                                ? value === undefined
                                    ? ''
                                    : JSON.stringify(value, null, 2)
                                : parameter.dataType === 'BOOL'
                                  ? value === true
                                      ? 'true'
                                      : value === false
                                        ? 'false'
                                        : undefined
                                  : (value ?? undefined);
                        return (
                            <Form.Item
                                key={`${modelId}:${parameter.name}:${parameter.dataType}`}
                                name={['parameterInputs', parameter.name]}
                                label={
                                    parameter.name === identityProperty
                                        ? `${parameter.name}（设备标识符）`
                                        : parameter.name
                                }
                                className={
                                    parameter.dataType === 'JSON' ? 'col-span-full' : undefined
                                }
                                initialValue={initialValue}
                                preserve={false}
                                rules={[
                                    ...(parameter.name === identityProperty
                                        ? [
                                              {
                                                  required: true,
                                                  message: '请输入设备标识符',
                                              },
                                          ]
                                        : []),
                                    {
                                        validator: (_, fieldValue) => {
                                            const parsed = deviceParameterInputSchema(
                                                parameter.dataType
                                            ).safeParse(fieldValue);
                                            return parsed.success
                                                ? Promise.resolve()
                                                : Promise.reject(
                                                      new Error(parsed.error.issues[0]?.message)
                                                  );
                                        },
                                    },
                                ]}
                            >
                                {parameter.dataType === 'DOUBLE' ? (
                                    <InputNumber className="w-full" placeholder="请输入数值" />
                                ) : parameter.dataType === 'BOOL' ? (
                                    <Select
                                        allowClear
                                        placeholder="请选择"
                                        options={[
                                            { value: 'true', label: '是' },
                                            { value: 'false', label: '否' },
                                        ]}
                                    />
                                ) : parameter.dataType === 'JSON' ? (
                                    <JsonEditor
                                        label={`${parameter.name}固有属性值`}
                                        height="140px"
                                    />
                                ) : (
                                    <Input placeholder="请输入固有属性值" />
                                )}
                            </Form.Item>
                        );
                    })}
                    <Form.Item className="col-span-full" name="remark" label="备注">
                        <Input.TextArea />
                    </Form.Item>
                </Form>
            </ConfigProvider>
        </FormModal>
    );
}
