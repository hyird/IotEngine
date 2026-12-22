import { useLayoutEffect, useMemo, useRef } from 'react';
import { FormModal } from '@/components/form_modal';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input } from '@/components/ui/input';
import { TreeSelect } from '@/components/ui/tree';
import { validateForm } from '@/utils/validation';
import { EDGE_ACTION_MODAL_Z_INDEX } from '../detail/edge_detail_context';
import { nodeNameSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import { groupSelectOptions } from '../inventory/group_view';
import { useAssignEdgeNodeGroup, useRenameEdgeNode } from '../inventory/inventory.service';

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
    const [form] = useForm<Edge.NameDto>();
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
                onFinish={(values) => {
                    const parsed = validateForm(form, nodeNameSchema, values);
                    if (parsed && node)
                        nodeName.mutate({ id: node.id, data: parsed }, { onSuccess: onClose });
                }}
            >
                <Field label="节点名称" name="name" required>
                    <Input maxLength={100} showCount placeholder="请输入节点名称" />
                </Field>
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
    const [form] = useForm<Edge.GroupDto>();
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
                <Field label="所属分组" name="groupId">
                    <TreeSelect
                        allowClear
                        treeDefaultExpandAll
                        treeData={edgeGroupOptions}
                        placeholder="不选则为未分组"
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
