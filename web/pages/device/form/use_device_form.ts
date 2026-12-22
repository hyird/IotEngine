import { Form } from 'antd';
import { useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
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
import type { Device } from '../device.types';
import {
    type DeviceFormValues,
    type DeviceSource,
    initializeDeviceForm,
    prepareDeviceSubmission,
} from './device_form';

const EMPTY_EDGE_NODES: Edge.Node[] = [];
const EMPTY_IO_MODELS: Protocol.Item[] = [];

export function useDeviceForm(
    open: boolean,
    editing: Device.Overview | null,
    linkOptions: Link.Option[],
    onFinish: (values: Device.CreateDto) => void
) {
    const [form] = Form.useForm<DeviceFormValues>();
    const [source, setSource] = useState<DeviceSource>('collector');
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
    const model = models?.list.find((item) => item.id === modelId);
    const current = modelId === editing?.protocol_config_id ? editing : null;
    const parameterDefinitions = model?.parameters ?? current?.parameterDefinitions ?? [];
    const identityProperty = model?.identityProperty ?? current?.identityProperty;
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
    const ioOptions = useMemo(() => {
        const options: { value: string; label: string; disabled: boolean }[] = [];
        if (source === 'io' || (source === 'edge' && nodeId)) {
            for (const item of ioModels) {
                const disabled =
                    !item.enabled || !externalIoCompatible(item.config as ExternalIoConfig, node);
                if (!disabled || item.id === selectedIoModelId)
                    options.push({ value: item.id, label: item.name, disabled });
            }
        }
        return options;
    }, [ioModels, node, selectedIoModelId, source, nodeId]);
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
        form.setFieldsValue(initializeDeviceForm(editing));
    }, [editing, form, linkOptions]);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        syncForm();
    }, [open, syncForm]);
    const submit = (values: DeviceFormValues) => {
        values.externalIo = form.getFieldValue('externalIo');
        if (source === 'collector') values.externalIo = null;
        if (source === 'io') values.externalIo = undefined;
        if (
            values.externalIo &&
            (!ioModel || !externalIoCompatible(ioModel.config as ExternalIoConfig, node))
        ) {
            form.setFields([
                {
                    name: ['externalIo', 'protocolConfigId'],
                    errors: ['请选择与当前节点兼容的外部 IO 方案'],
                },
            ]);
            return;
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
        }
        const data = prepareDeviceSubmission(values, {
            source,
            nodeId,
            edgeProtocol,
            edgeTransport,
            edgeMode,
            protocol,
            showHeartbeat,
            showRegistration,
            parameterDefinitions,
            editing,
        });
        if (data) onFinish(data);
    };
    return {
        form,
        submit,
        protocol,
        showHeartbeat,
        showRegistration,
        connection: {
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
        },
        acquisition: {
            source,
            protocol,
            modelOptions,
            ioSupported,
            ioOptions,
            nodeId,
            selectedIoModelId,
            ioModel,
            node,
        },
        parameters: { modelId, parameterDefinitions, identityProperty, editing },
    };
}
