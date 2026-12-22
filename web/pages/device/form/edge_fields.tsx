import { Field, useFormInstance } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import type { Link } from '../../link/link.types';
import type { DeviceFormValues } from './device_form';
import type { useDeviceForm } from './use_device_form';

const protocolsForConnection = (transport?: string, mode?: string): Link.Protocol[] =>
    transport === 'serial'
        ? ['Modbus', 'DLT645']
        : mode === 'TCP Server'
          ? ['Modbus', 'SL651', 'MC', 'FINS', 'DLT645']
          : ['Modbus', 'S7', 'MC', 'FINS', 'DLT645'];

type EdgeFieldsProps = Pick<
    ReturnType<typeof useDeviceForm>['connection'],
    'edgeTransport' | 'edgeMode' | 'edgeProtocol' | 'node' | 'clearChannel'
>;
export function EdgeFields({
    edgeTransport,
    edgeMode,
    edgeProtocol,
    node,
    clearChannel,
}: EdgeFieldsProps) {
    const form = useFormInstance<DeviceFormValues>();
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
        <Field name="edge_protocol" label="协议" rules={[{ required: true }]}>
            <Select
                placeholder="请选择协议"
                disabled={!edgeTransport || (edgeTransport === 'tcp' && !edgeMode)}
                options={protocolsForConnection(edgeTransport, edgeMode).map((value) => ({
                    value,
                    label: value,
                }))}
                onChange={clearChannel}
            />
        </Field>
    );
    return (
        <>
            <Field name="edge_transport" label="传输方式" rules={[{ required: true }]}>
                <Select
                    options={(['tcp', 'serial'] as const).map((value) => ({
                        value,
                        label: value === 'tcp' ? 'TCP' : '串口',
                    }))}
                    onChange={(value) =>
                        changeConnection({
                            edge_transport: value,
                            edge_interface: undefined,
                            edge_mode: edgeMode ?? 'TCP Client',
                            serial_baud_rate: form.getFieldValue('serial_baud_rate') ?? 9600,
                            serial_data_bits: form.getFieldValue('serial_data_bits') ?? 8,
                            serial_stop_bits: form.getFieldValue('serial_stop_bits') ?? 1,
                            serial_parity: form.getFieldValue('serial_parity') ?? 'none',
                        })
                    }
                />
            </Field>
            <Field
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
                                node?.interfaces?.find((port) => port.name === value)?.ipv4
                            );
                    }}
                />
            </Field>
            {edgeTransport === 'tcp' ? (
                <>
                    <Field name="edge_mode" label="TCP 模式" rules={[{ required: true }]}>
                        <Select
                            options={(['TCP Client', 'TCP Server'] as const).map((value) => ({
                                value,
                                label: value,
                            }))}
                            onChange={(value) => changeConnection({ edge_mode: value })}
                        />
                    </Field>
                    {protocolField}
                    <Field
                        name="edge_ip"
                        label={edgeMode === 'TCP Server' ? '监听 IP' : '目标 IP'}
                        rules={[{ required: true }]}
                    >
                        <Input />
                    </Field>
                    <Field
                        name="edge_port"
                        label={edgeMode === 'TCP Server' ? '监听端口' : '目标端口'}
                        rules={[{ required: true }]}
                    >
                        <NumberInput className="w-full" min={1} max={65535} />
                    </Field>
                </>
            ) : (
                <>
                    {protocolField}
                    <Field name="serial_baud_rate" label="波特率" rules={[{ required: true }]}>
                        <NumberInput className="w-full" min={300} max={4000000} />
                    </Field>
                    <Field name="serial_data_bits" label="数据位">
                        <Select options={[5, 6, 7, 8].map((value) => ({ value }))} />
                    </Field>
                    <Field name="serial_parity" label="校验位">
                        <Select
                            options={[
                                { value: 'none', label: '无 (N)' },
                                { value: 'even', label: '偶校验 (E)' },
                                { value: 'odd', label: '奇校验 (O)' },
                            ]}
                        />
                    </Field>
                    <Field name="serial_stop_bits" label="停止位">
                        <Select options={[1, 2].map((value) => ({ value }))} />
                    </Field>
                </>
            )}
        </>
    );
}
