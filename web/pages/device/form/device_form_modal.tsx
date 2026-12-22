import { ConfigProvider, Divider, Form, Input } from 'antd';
import { FormModal } from '@/components/form_modal';
import type { Link } from '../../link/link.types';
import type { Device, DeviceGroup } from '../device.types';
import { AcquisitionFields } from './acquisition_fields';
import { ConnectionFields } from './connection_fields';
import { PacketFields } from './packet_fields';
import { ParameterFields } from './parameter_fields';
import { RuntimeFields } from './runtime_fields';
import { useDeviceForm } from './use_device_form';

interface DeviceFormModalProps {
    open: boolean;
    editing: Device.Overview | null;
    loading: boolean;
    linkOptions: Link.Option[];
    groups: DeviceGroup.TreeItem[];
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: Device.CreateDto) => void;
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
    const {
        form,
        submit,
        protocol,
        showHeartbeat,
        showRegistration,
        connection,
        acquisition,
        parameters,
    } = useDeviceForm(open, editing, linkOptions, onFinish);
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
                    onFinish={submit}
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
                        <Input
                            maxLength={100}
                            autoCorrect="off"
                            autoCapitalize="none"
                            spellCheck={false}
                            inputMode={protocol === 'DLT645' ? 'numeric' : 'text'}
                        />
                    </Form.Item>
                    <ConnectionFields {...connection} />
                    <AcquisitionFields {...acquisition} />
                    {(showRegistration || showHeartbeat) && (
                        <Divider
                            className="col-span-full"
                            style={{ margin: '8px 0 12px' }}
                            titlePlacement="start"
                        >
                            连接识别
                        </Divider>
                    )}
                    {showRegistration && <PacketFields name="registration" label="注册包" />}
                    {showHeartbeat && <PacketFields name="heartbeat" label="心跳包" />}
                    <RuntimeFields groups={groups} />
                    <ParameterFields {...parameters} />
                    <Form.Item className="col-span-full" name="remark" label="备注">
                        <Input.TextArea />
                    </Form.Item>
                </Form>
            </ConfigProvider>
        </FormModal>
    );
}
