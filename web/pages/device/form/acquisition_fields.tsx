import { DataTable } from '@/components/ui/data_table';
import { Notice } from '@/components/ui/feedback';
import { Field, useFormInstance } from '@/components/ui/form';
import { NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { externalIoCompatible } from '../../protocol/protocol.service';
import type { DeviceFormValues } from './device_form';
import type { useDeviceForm } from './use_device_form';

export function AcquisitionFields({
    source,
    protocol,
    modelOptions,
    ioSupported,
    ioOptions,
    nodeId,
    selectedIoModelId,
    ioModel,
    node,
}: ReturnType<typeof useDeviceForm>['acquisition']) {
    const form = useFormInstance<DeviceFormValues>();
    const ioPoints = ioModel?.config.points ?? [];
    return (
        <>
            <SectionDivider className="col-span-full" style={{ margin: '8px 0 12px' }}>
                采集配置
            </SectionDivider>
            <Field
                name="protocol_config_id"
                label={source === 'io' ? '外部 IO 方案' : '设备类型'}
                rules={[{ required: true }]}
            >
                <Select
                    disabled={!protocol || (source === 'io' && !ioSupported)}
                    options={source === 'io' ? ioOptions : modelOptions}
                />
            </Field>
            {source !== 'collector' && nodeId && (
                <div className="col-span-full">
                    <SectionDivider style={{ margin: '8px 0 12px' }}>外部 IO</SectionDivider>
                    {!ioSupported && (
                        <Notice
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
                        <Field label="外部 IO 方案">
                            <Select
                                allowClear
                                disabled={!ioSupported}
                                value={selectedIoModelId}
                                options={ioOptions}
                                onChange={(id: string | undefined) =>
                                    form.setFieldValue(
                                        'externalIo',
                                        id ? { protocolConfigId: id } : null
                                    )
                                }
                            />
                        </Field>
                    )}
                    {selectedIoModelId &&
                        ioModel &&
                        !externalIoCompatible(ioModel.config, node) && (
                            <Notice
                                className="mb-3"
                                type="error"
                                showIcon
                                title="当前方案与节点不兼容，请更换方案或节点。"
                            />
                        )}
                    {selectedIoModelId && ioPoints.length > 0 && (
                        <DataTable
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
                    <Field name="slave_id" label="从站地址" rules={[{ required: true }]}>
                        <NumberInput className="w-full" min={1} max={247} />
                    </Field>
                    {source === 'collector' && (
                        <Field name="modbus_mode" label="Modbus 模式" rules={[{ required: true }]}>
                            <Select
                                options={['TCP', 'RTU'].map((value) => ({
                                    value,
                                    label: value,
                                }))}
                            />
                        </Field>
                    )}
                </>
            )}
        </>
    );
}
