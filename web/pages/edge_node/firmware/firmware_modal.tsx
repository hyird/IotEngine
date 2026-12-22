import { Button, Flex, Form, Progress, Switch, Upload } from 'antd';
import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { validateForm } from '@/utils/validation';
import { EDGE_ACTION_MODAL_Z_INDEX } from '../detail/edge_detail_context';
import { firmwareUpgradeSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { formatBytes } from '../logic/node_format';
import { useFirmwareUpload } from './use_firmware_upload';

export function FirmwareUpgradeModal({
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
    const [form] = Form.useForm<Edge.FirmwareUpgradeDto>();
    const firmwareUpgrade = useFirmwareUpload();
    const firmwareUploadProgress = firmwareUpgrade.progress;
    const firmwareFile = Form.useWatch('file', form);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        firmwareUpgrade.reset();
        form.resetFields();
        form.setFieldsValue({ keepSettings: true });
    }, [firmwareUpgrade, form, node, open]);
    return (
        <FormModal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            title={`上传固件并刷写${node ? ` · ${node.name || node.imei}` : ''}`}
            onCancel={() => {
                if (firmwareUpgrade.isPending) return;
                onClose();
            }}
            afterClose={() => {
                form.resetFields();
                firmwareUpgrade.reset();
                afterClose?.();
            }}
            onOk={() => form.submit()}
            okButtonProps={{ danger: true, disabled: !firmwareFile }}
            cancelButtonProps={{ disabled: firmwareUpgrade.isPending }}
            closable={!firmwareUpgrade.isPending}
            keyboard={!firmwareUpgrade.isPending}
            maskClosable={!firmwareUpgrade.isPending}
            confirmLoading={firmwareUpgrade.isPending}
            destroyOnHidden
        >
            <Form
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    const parsed = validateForm(form, firmwareUpgradeSchema, values);
                    if (parsed && node) firmwareUpgrade.upload(node.id, parsed, onClose);
                }}
            >
                <Form.Item
                    label="当前节点固件文件"
                    name="file"
                    required
                    tooltip="最大 128 MiB。上传完成后平台计算 SHA-256，并立即只向当前节点下发；刷写重启后，固件版本以节点实际报告为准。"
                    getValueFromEvent={(event) => event?.fileList?.[0]?.originFileObj}
                >
                    <Upload
                        beforeUpload={() => false}
                        maxCount={1}
                        accept=".bin,.img"
                        disabled={firmwareUpgrade.isPending}
                    >
                        <Button disabled={firmwareUpgrade.isPending}>选择固件</Button>
                    </Upload>
                </Form.Item>
                {firmwareUploadProgress && (
                    <div className="mb-5 rounded-lg border border-slate-200 bg-slate-50 px-4 py-3">
                        <Flex justify="space-between" gap={12} className="mb-2 text-xs">
                            <span className="font-medium text-slate-700">
                                {firmwareUpgrade.isError
                                    ? '上传失败，可直接重试'
                                    : firmwareUploadProgress.percent >= 100
                                      ? '上传完成，平台正在校验并创建刷写任务'
                                      : '正在上传固件到平台'}
                            </span>
                            <span className="shrink-0 text-slate-500">
                                {formatBytes(firmwareUploadProgress.loadedBytes)} /{' '}
                                {formatBytes(firmwareUploadProgress.totalBytes)}
                            </span>
                        </Flex>
                        <Progress
                            percent={firmwareUploadProgress.percent}
                            status={firmwareUpgrade.isError ? 'exception' : 'active'}
                            size="small"
                        />
                    </div>
                )}
                <Form.Item
                    label="保留 UCI 配置"
                    name="keepSettings"
                    valuePropName="checked"
                    extra={
                        <span className="text-red-500">
                            节点将下载固件、校验大小和 SHA-256，然后调用
                            sysupgrade；请确认固件与目标硬件完全匹配。
                        </span>
                    }
                >
                    <Switch />
                </Form.Item>
            </Form>
        </FormModal>
    );
}
