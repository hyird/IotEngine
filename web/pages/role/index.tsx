import { Button } from '@heroui/react/button';
import { useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { PageContainer } from '@/components/page_container';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Result } from '@/components/ui/feedback';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input, SearchInput, TextArea } from '@/components/ui/input';
import { Pagination } from '@/components/ui/pagination';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { SUPERADMIN_ROLE_CODE } from '@/config/app';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { usePermissions } from '@/hooks/use_permission';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { validateForm } from '@/utils/validation';
import { createRoleSchema, updateRoleSchema } from './role.schema';
import { useRoleDelete, useRoleList, useRoleSave } from './role.service';
import type { Role } from './role.types';

const permissionOptions = [
    ['system:role:query', '查询角色'],
    ['system:role:add', '新增角色'],
    ['system:role:edit', '编辑角色'],
    ['system:role:delete', '删除角色'],
    ['system:dept:query', '查询部门'],
    ['system:dept:add', '新增部门'],
    ['system:dept:edit', '编辑部门'],
    ['system:dept:delete', '删除部门'],
    ['system:user:query', '查询用户'],
    ['system:user:add', '新增用户'],
    ['system:user:edit', '编辑用户'],
    ['system:user:delete', '删除用户'],
    ['iot:link:query', '查询链路'],
    ['iot:link:add', '新增链路'],
    ['iot:link:edit', '编辑链路'],
    ['iot:link:delete', '删除链路'],
    ['iot:protocol:query', '查询协议配置'],
    ['iot:protocol:add', '新增协议配置'],
    ['iot:protocol:edit', '编辑协议配置'],
    ['iot:protocol:delete', '删除协议配置'],
    ['iot:protocol:import', '导入协议配置'],
    ['iot:protocol:export', '导出协议配置'],
    ['iot:device:query', '查询设备'],
    ['iot:device:add', '新增设备'],
    ['iot:device:edit', '编辑设备'],
    ['iot:device:delete', '删除设备'],
    ['iot:device:share', '分享设备'],
    ['iot:device:command', '下发设备命令'],
    ['iot:alert:query', '查询告警'],
    ['iot:alert:add', '新增告警规则'],
    ['iot:alert:edit', '编辑告警规则'],
    ['iot:alert:delete', '删除告警规则'],
    ['iot:alert:ack', '确认告警'],
    ['iot:sync:query', '查询数据同步'],
    ['iot:sync:add', '新增同步规则'],
    ['iot:sync:edit', '编辑同步规则'],
    ['iot:sync:delete', '删除同步规则'],
    ['iot:gb28181:query', '查询 GB28181 设备与视频'],
    ['iot:gb28181:control', '控制 GB28181 预览与云台'],
    ['iot:gb28181:record', '查询与回放 GB28181 录像'],
    ['iot:device-group:query', '查询设备分组'],
    ['iot:device-group:add', '新增设备分组'],
    ['iot:device-group:edit', '编辑设备分组'],
    ['iot:device-group:delete', '删除设备分组'],
    ['iot:device-group:share', '分享设备分组'],
    ['iot:open-access:query', '查询开放接入'],
    ['iot:open-access:add', '新增开放接入配置'],
    ['iot:open-access:edit', '编辑开放接入配置'],
    ['iot:open-access:delete', '删除开放接入配置'],
    ['iot:edge:query', '查询边缘节点'],
    ['iot:edge:edit', '审批边缘节点'],
    ['iot:edge:config', '配置边缘节点'],
    ['iot:edge:firmware', '上传与刷写边缘固件'],
    ['iot:edge:terminal', '访问边缘 Web 终端'],
    ['iot:vpn:query', '查询边缘节点 VPN'],
    ['iot:vpn:add', '新增 VPN 网络与路由'],
    ['iot:vpn:edit', '编辑与下发 VPN 配置'],
    ['iot:vpn:enroll', '创建 VPN Enrollment'],
    ['iot:vpn:revoke', '撤销 VPN Peer'],
].map(([value, label]) => ({ value, label }));
type RoleFormValues = Role.CreateDto & {
    id?: string;
};
export function SystemRolePage() {
    const [keyword, setKeyword] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 10 });
    const [editing, setEditing] = useState<Role.Item | null>(null);
    const [open, setOpen] = useState(false);
    const [form] = useForm<RoleFormValues>();

    const { has } = usePermissions();
    const { containerRef: tableAreaRef, scrollY: tableScrollY } = useTableScrollY();
    const canQuery = has('system:role:query');
    const canAdd = has('system:role:add');
    const canEdit = has('system:role:edit');
    const canDelete = has('system:role:delete');
    const { run: search } = useDebounceFn((value: string) => {
        setKeyword(value);
        setPagination((current) => ({ ...current, page: 1 }));
    }, 300);
    const { data, isLoading } = useRoleList(
        { ...pagination, keyword: keyword || undefined },
        { enabled: canQuery }
    );
    const save = useRoleSave();
    const remove = useRoleDelete();
    const showCreate = () => {
        setEditing(null);
        form.resetFields();
        form.setFieldsValue({ status: 'enabled', permissions: [] });
        setOpen(true);
    };
    const showEdit = (role: Role.Item) => {
        setEditing(role);
        form.resetFields();
        form.setFieldsValue({ ...role });
        setOpen(true);
    };
    const submit = (values: RoleFormValues) => {
        if (editing) {
            const validated = validateForm(form, updateRoleSchema, values);
            if (!validated) return;
            save.mutate({ ...validated, id: editing.id } as RoleFormValues, {
                onSuccess: () => setOpen(false),
            });
            return;
        }
        const validated = validateForm(form, createRoleSchema, values);
        if (validated) save.mutate(validated, { onSuccess: () => setOpen(false) });
    };
    const confirmDelete = (role: Role.Item) => {
        dialog.confirm({
            title: `确认删除角色「${role.name}」吗？`,
            content: '仍有用户使用的角色不能删除。',
            okButtonProps: { danger: true },
            onOk: () => remove.mutate(role.id),
        });
    };
    if (!canQuery) {
        return (
            <PageContainer>
                <Result status="403" title="无权限" subTitle="您没有查询角色的权限" />
            </PageContainer>
        );
    }
    const columns: ColumnsType<Role.Item> = [
        { title: '角色名称', dataIndex: 'name' },
        { title: '角色编码', dataIndex: 'code' },
        { title: '描述', dataIndex: 'description', render: (value) => value || '-' },
        {
            title: '权限',
            dataIndex: 'permissions',
            render: (permissions: string[]) =>
                permissions.includes('*') ? (
                    <StatusChip color="gold">全部权限</StatusChip>
                ) : (
                    <StatusChip>{permissions.length} 项</StatusChip>
                ),
        },
        {
            title: '状态',
            dataIndex: 'status',
            render: (value: Role.Status) => <StatusTag status={value} />,
        },
        {
            title: '操作',
            key: 'actions',
            width: 140,
            render: (_, role) => {
                const builtin = role.code === SUPERADMIN_ROLE_CODE;
                return (
                    <div className="inline-flex items-center gap-2">
                        {canEdit && (
                            <Button
                                className="text-accent"
                                variant="ghost"
                                isDisabled={builtin}
                                onPress={() => showEdit(role)}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <Button
                                variant="danger-soft"
                                isDisabled={builtin}
                                onPress={() => confirmDelete(role)}
                            >
                                删除
                            </Button>
                        )}
                    </div>
                );
            },
        },
    ];
    return (
        <PageContainer
            header={
                <div className="flex flex-wrap items-center justify-between gap-3">
                    <div className="flex items-center gap-1.5">
                        <h2 className="m-0 text-lg font-semibold text-foreground">角色管理</h2>
                        <HelpTip title="维护角色权限与可用状态" />
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <SearchInput
                            allowClear
                            placeholder="角色名称 / 编码"
                            onChange={(event) => search(event.target.value)}
                            className="w-[240px] max-w-full"
                        />
                        {canAdd && <Button onPress={showCreate}>新建角色</Button>}
                    </div>
                </div>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={data?.total || 0}
                        showSizeChanger
                        showTotal={(total) => `共 ${total} 条`}
                        onChange={(page, pageSize) => setPagination({ page, pageSize })}
                    />
                </div>
            }
        >
            <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                <DataTable
                    rowKey="id"
                    columns={columns}
                    dataSource={data?.list || []}
                    loading={isLoading}
                    pagination={false}
                    scroll={{ x: 'max-content', y: tableScrollY }}
                />
            </div>
            <FormModal
                open={open}
                title={editing ? '编辑角色' : '新建角色'}
                onCancel={() => setOpen(false)}
                afterClose={() => setEditing(null)}
                onOk={() => form.submit()}
                confirmLoading={save.isPending}
                destroyOnHidden
            >
                <Form form={form} onFinish={submit}>
                    <Field name="id" hidden>
                        <Input />
                    </Field>
                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Field label="角色名称" name="name" required>
                            <Input maxLength={128} placeholder="请输入角色名称" />
                        </Field>
                        <Field label="角色编码" name="code" required>
                            <Input maxLength={64} placeholder="请输入角色编码" />
                        </Field>
                    </div>
                    <Field label="描述" name="description">
                        <TextArea rows={3} maxLength={500} placeholder="可选描述" />
                    </Field>
                    <Field label="权限" name="permissions">
                        <Select
                            mode="multiple"
                            allowClear
                            showSearch
                            placeholder="选择角色权限"
                            options={permissionOptions}
                        />
                    </Field>
                    <Field label="状态" name="status" required>
                        <Select
                            options={[
                                { value: 'enabled', label: '启用' },
                                { value: 'disabled', label: '禁用' },
                            ]}
                        />
                    </Field>
                </Form>
            </FormModal>
        </PageContainer>
    );
}

export default SystemRolePage;
