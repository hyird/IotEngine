import { Button, Flex, Form, Input, Progress, Switch, TreeSelect, Upload } from 'antd';
import { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { validateForm } from '@/utils/validation';
import { firmwareUpgradeSchema, nodeNameSchema } from '../edge_node.schema';
import {
    useAssignEdgeNodeGroup,
    useFirmwareUpgradeMutation,
    useRenameEdgeNode,
} from '../edge_node.service';
import type { Edge } from '../edge_node.types';
import { EDGE_ACTION_MODAL_Z_INDEX, formatBytes, groupSelectOptions } from './edge_detail_context';

export function RenameNodeModal({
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
    const [form] = Form.useForm<Edge.NameDto>();
    const nodeName = useRenameEdgeNode();
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        form.resetFields();
        form.setFieldsValue({ name: node.name || node.hostname });
    }, [form, node, open]);
    return (
        <FormModal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            title={`修改节点名称${node ? ` · ${node.imei}` : ''}`}
            onCancel={onClose}
            afterClose={() => {
                form.resetFields();
                afterClose?.();
            }}
            onOk={() => form.submit()}
            confirmLoading={nodeName.isPending}
            forceRender
            destroyOnHidden
        >
            <Form
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    const parsed = validateForm(form, nodeNameSchema, values);
                    if (parsed && node)
                        nodeName.mutate({ id: node.id, data: parsed }, { onSuccess: onClose });
                }}
            >
                <Form.Item label="节点名称" name="name" required>
                    <Input maxLength={100} showCount placeholder="请输入节点名称" />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

export function GroupNodeModal({
    open,
    node,
    edgeGroups,
    onClose,
    afterClose,
}: {
    open: boolean;
    node?: Edge.Node;
    edgeGroups: Edge.GroupTreeItem[];
    onClose: () => void;
    afterClose?: () => void;
}) {
    const [form] = Form.useForm<Edge.GroupDto>();
    const nodeGroup = useAssignEdgeNodeGroup();
    const edgeGroupOptions = useMemo(() => groupSelectOptions(edgeGroups), [edgeGroups]);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        form.resetFields();
        form.setFieldsValue({ groupId: node.groupId || '' });
    }, [form, node, open]);
    return (
        <FormModal
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            title={`设置节点分组${node ? ` · ${node.name || node.imei}` : ''}`}
            onCancel={onClose}
            afterClose={() => {
                form.resetFields();
                afterClose?.();
            }}
            onOk={() => form.submit()}
            confirmLoading={nodeGroup.isPending}
            forceRender
            destroyOnHidden
        >
            <Form
                form={form}
                layout="vertical"
                onFinish={(values) => {
                    if (!node) return;
                    nodeGroup.mutate(
                        {
                            id: node.id,
                            data: { groupId: values.groupId || '' },
                        },
                        { onSuccess: onClose }
                    );
                }}
            >
                <Form.Item label="所属分组" name="groupId">
                    <TreeSelect
                        allowClear
                        treeDefaultExpandAll
                        treeData={edgeGroupOptions}
                        placeholder="不选则为未分组"
                    />
                </Form.Item>
            </Form>
        </FormModal>
    );
}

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
    const firmwareUpgrade = useFirmwareUpgradeMutation();
    const [firmwareUploadProgress, setFirmwareUploadProgress] =
        useState<Edge.FirmwareUploadProgress>();
    const firmwareFile = Form.useWatch('file', form);
    const prevOpenRef = useRef(false);
    useLayoutEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen || !node) return;
        firmwareUpgrade.reset();
        setFirmwareUploadProgress(undefined);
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
                setFirmwareUploadProgress(undefined);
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
                    if (parsed && node) {
                        setFirmwareUploadProgress({
                            loadedBytes: 0,
                            totalBytes: parsed.file.size,
                            percent: 0,
                        });
                        firmwareUpgrade.mutate(
                            {
                                id: node.id,
                                data: parsed,
                                onProgress: setFirmwareUploadProgress,
                            },
                            { onSuccess: onClose }
                        );
                    }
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
