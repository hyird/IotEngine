import { useEffect, useMemo, useRef } from 'react';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input, NumberInput, TextArea } from '@/components/ui/input';
import { Select } from '@/components/ui/select';
import { TreeSelect } from '@/components/ui/tree';
import { FormModal } from './form_modal';

export type GroupStatus = 'enabled' | 'disabled';

/** 分组树节点的公共形状；各模块 DTO 的字段命名由调用方映射。 */
export interface GroupTreeNode {
    id: string;
    name: string;
    children?: GroupTreeNode[];
}

export interface GroupFormValues {
    id?: string;
    name: string;
    parentId?: string;
    sortOrder: number;
    status: GroupStatus;
    remark?: string;
}

export interface GroupFormModalProps {
    open: boolean;
    /** 弹窗标题中的对象名称，如「分组」「边缘节点分组」。 */
    noun: string;
    editing: GroupFormValues | null;
    parentId: string | null;
    groups: readonly GroupTreeNode[];
    saving: boolean;
    remarkMaxLength?: number;
    onCancel: () => void;
    afterClose?: () => void;
    onFinish: (values: GroupFormValues) => void;
}

interface ParentOption {
    value: string;
    title: string;
    children?: ParentOption[];
}

function parentOptions(nodes: readonly GroupTreeNode[], excludeId?: string): ParentOption[] {
    return nodes
        .filter((node) => node.id !== excludeId)
        .map((node) => ({
            value: node.id,
            title: node.name,
            children: node.children?.length ? parentOptions(node.children, excludeId) : undefined,
        }));
}

const STATUS_OPTIONS = [
    { value: 'enabled', label: '启用' },
    { value: 'disabled', label: '禁用' },
];

export function GroupFormModal({
    open,
    noun,
    editing,
    parentId,
    groups,
    saving,
    remarkMaxLength,
    onCancel,
    afterClose,
    onFinish,
}: GroupFormModalProps) {
    const [form] = useForm<GroupFormValues>();
    const prevOpenRef = useRef(false);
    useEffect(() => {
        const wasOpen = prevOpenRef.current;
        prevOpenRef.current = open;
        if (!open || wasOpen) return;
        form.resetFields();
        form.setFieldsValue(
            editing
                ? { ...editing, parentId: editing.parentId || undefined }
                : { parentId: parentId || undefined, sortOrder: 0, status: 'enabled' }
        );
    }, [editing, form, open, parentId]);
    const treeData = useMemo(() => parentOptions(groups, editing?.id), [groups, editing?.id]);
    return (
        <FormModal
            open={open}
            title={editing ? `编辑${noun}` : `新建${noun}`}
            okText="确定"
            cancelText="取消"
            confirmLoading={saving}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={() => form.submit()}
            destroyOnHidden
        >
            <Form form={form} onFinish={onFinish}>
                <Field name="id" hidden>
                    <Input />
                </Field>
                <Field
                    label="分组名称"
                    name="name"
                    rules={[{ required: true, message: '请输入分组名称' }]}
                >
                    <Input placeholder="请输入分组名称" maxLength={100} />
                </Field>
                <Field label="上级分组" name="parentId">
                    <TreeSelect
                        allowClear
                        treeData={treeData}
                        placeholder="不选则为顶级分组"
                        treeDefaultExpandAll
                    />
                </Field>
                <Field label="排序" name="sortOrder">
                    <NumberInput className="!w-full" min={0} placeholder="数值越小越靠前" />
                </Field>
                <Field
                    label="状态"
                    name="status"
                    rules={[{ required: true, message: '请选择状态' }]}
                >
                    <Select options={STATUS_OPTIONS} />
                </Field>
                <Field label="备注" name="remark">
                    <TextArea rows={2} maxLength={remarkMaxLength} placeholder="可选备注" />
                </Field>
            </Form>
        </FormModal>
    );
}
