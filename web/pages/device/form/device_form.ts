import type { Link } from '../../link/link.types';
import { deviceParameterValues } from '../device.schema';
import type { Device, EdgeConnection } from '../device.types';

export type DeviceSource = 'collector' | 'edge' | 'io';
export type DeviceFormValues = Device.CreateDto &
    EdgeConnection & {
        parameterInputs?: Record<string, unknown>;
        edge_protocol?: Link.Protocol;
    };

export function initializeDeviceForm(editing: Device.Overview | null): Partial<DeviceFormValues> {
    return editing
        ? {
              ...editing,
              serial_baud_rate: editing.serial_baud_rate ?? 9600,
              serial_data_bits: editing.serial_data_bits ?? 8,
              serial_stop_bits: editing.serial_stop_bits ?? 1,
              serial_parity: editing.serial_parity ?? 'none',
              edge_protocol:
                  editing.protocol_type === 'ExternalIO' ? undefined : editing.protocol_type,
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
          };
}

interface SubmissionContext {
    source: DeviceSource;
    nodeId?: string;
    edgeProtocol?: Link.Protocol;
    edgeTransport?: EdgeConnection['edge_transport'];
    edgeMode?: EdgeConnection['edge_mode'];
    protocol?: Device.Overview['protocol_type'];
    showHeartbeat: boolean;
    showRegistration: boolean;
    parameterDefinitions: NonNullable<Device.Overview['parameterDefinitions']>;
    editing: Device.Overview | null;
}

export function prepareDeviceSubmission(
    values: DeviceFormValues,
    {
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
    }: SubmissionContext
): Device.CreateDto | undefined {
    if (
        editing &&
        JSON.stringify(values.externalIo ?? null) === JSON.stringify(editing.externalIo ?? null) &&
        nodeId === editing.edge_node_id &&
        values.protocol_config_id === editing.protocol_config_id
    ) {
        values.externalIo = undefined;
    }
    if (source === 'io') {
        if (!nodeId) return;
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
        if (protocol === 'Modbus') values.modbus_mode = edgeTransport === 'serial' ? 'RTU' : 'TCP';
    } else values.edge_connection = undefined;
    if (!showHeartbeat) values.heartbeat = { mode: 'OFF' };
    if (!showRegistration) values.registration = { mode: 'OFF' };
    for (const item of [values.heartbeat, values.registration]) {
        if (item?.mode === 'HEX' && item.content) item.content = item.content.replace(/\s/g, '');
    }
    if (protocol === 'SL651') values.device_code = values.device_code.padStart(10, '0');
    if (protocol === 'DLT645') values.device_code = values.device_code.padStart(12, '0');
    values.parameters = deviceParameterValues(
        parameterDefinitions,
        values.parameterInputs ?? {},
        editing?.parameters
    );
    delete values.parameterInputs;
    return values;
}
