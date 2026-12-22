import { useLayoutEffect, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Switch } from '@/components/ui/choice';
import { Progress } from '@/components/ui/feedback';
import { Field, Form, useForm, useWatch } from '@/components/ui/form';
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
    const [form] = useForm<Edge.FirmwareUpgradeDto>();
    const firmwareUpgrade = useFirmwareUpload();
    const firmwareUploadProgress = firmwareUpgrade.progress;
    const firmwareFile = useWatch('file', form);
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
                onFinish={(values) => {
                    const parsed = validateForm(form, firmwareUpgradeSchema, values);
                    if (parsed && node) firmwareUpgrade.upload(node.id, parsed, onClose);
                }}
            >
                <Field
                    label="当前节点固件文件"
                    name="file"
                    getValueProps={() => ({})}
                    required
                    tooltip="最大 128 MiB。上传完成后平台计算 SHA-256，并立即只向当前节点下发；刷写重启后，固件版本以节点实际报告为准。"
                    getValueFromEvent={(event) => event.currentTarget.files?.[0]}
                >
                    <input
                        type="file"
                        accept=".bin,.img"
                        disabled={firmwareUpgrade.isPending}
                        className="w-full text-sm file:me-3 file:rounded-md file:bg-default file:px-3 file:py-2 file:font-medium"
                    />
                </Field>
                {firmwareUploadProgress && (
                    <div className="mb-5 rounded-lg border border-separator bg-surface-secondary px-4 py-3">
                        <div className="flex justify-between gap-3 mb-2 text-xs">
                            <span className="font-medium text-secondary">
                                {firmwareUpgrade.isError
                                    ? '上传失败，可直接重试'
                                    : firmwareUploadProgress.percent >= 100
                                      ? '上传完成，平台正在校验并创建刷写任务'
                                      : '正在上传固件到平台'}
                            </span>
                            <span className="shrink-0 text-muted">
                                {formatBytes(firmwareUploadProgress.loadedBytes)} /{' '}
                                {formatBytes(firmwareUploadProgress.totalBytes)}
                            </span>
                        </div>
                        <Progress
                            percent={firmwareUploadProgress.percent}
                            status={firmwareUpgrade.isError ? 'exception' : 'active'}
                        />
                    </div>
                )}
                <Field
                    label="保留 UCI 配置"
                    name="keepSettings"
                    valuePropName="checked"
                    extra={
                        <span className="text-danger">
                            节点将下载固件、校验大小和 SHA-256，然后调用
                            sysupgrade；请确认固件与目标硬件完全匹配。
                        </span>
                    }
                >
                    <Switch />
                </Field>
            </Form>
        </FormModal>
    );
}
