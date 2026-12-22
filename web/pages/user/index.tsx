import { Button } from '@heroui/react/button';
import { useMemo, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { HelpTip } from '@/components/help_tip';
import { PageContainer } from '@/components/page_container';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Result } from '@/components/ui/feedback';
import { Field, Form, useForm } from '@/components/ui/form';
import { Input, PasswordInput, SearchInput } from '@/components/ui/input';
import { Pagination } from '@/components/ui/pagination';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { usePermissions } from '@/hooks/use_permission';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { validateForm } from '@/utils/validation';
import { useDeptOptions } from '../dept/dept.service';
import type { Dept } from '../dept/dept.types';
import { useRoleOptions } from '../role/role.service';
import type { Role } from '../role/role.types';
import { createUserSchema, updateUserSchema } from './user.schema';
import { useUserDelete, useUserList, useUserSave } from './user.service';
import type { User } from './user.types';

/**
 * 用户管理
 */

const EMPTY_ROLE_OPTIONS: Role.Option[] = [];
const EMPTY_DEPT_OPTIONS: Dept.Option[] = [];
interface UserFormValues {
    id?: string;
    username: string;
    password?: string;
    nickname?: string;
    phone?: string;
    email?: string;
    status: User.Status;
    department_id?: string;
    role_ids?: string[];
}
const SystemUserPage = () => {
    const [keyword, setKeyword] = useState('');
    const [pagination, setPagination] = useState({ page: 1, pageSize: 10 });
    const [modalVisible, setModalVisible] = useState(false);
    const [editing, setEditing] = useState<User.Item | null>(null);
    const [form] = useForm<UserFormValues>();

    const { has } = usePermissions();
    const { containerRef: tableAreaRef, scrollY: tableScrollY } = useTableScrollY();
    const canQuery = has('system:user:query');
    const canAdd = has('system:user:add');
    const canEdit = has('system:user:edit');
    const canDelete = has('system:user:delete');
    const canQueryDept = has('system:dept:query');
    const doSearch = (value: string) => {
        setKeyword(value);
        setPagination((prev) => ({ ...prev, page: 1 }));
    };
    const { run: debouncedSearch } = useDebounceFn(doSearch, 300);
    const { data: userPage, isLoading: loadingUsers } = useUserList(
        {
            page: pagination.page,
            pageSize: pagination.pageSize,
            keyword: keyword || undefined,
        },
        { enabled: canQuery }
    );
    const { data: roleOptions = EMPTY_ROLE_OPTIONS } = useRoleOptions({
        enabled: canAdd || canEdit,
    });
    const { data: departmentOptions = EMPTY_DEPT_OPTIONS } = useDeptOptions({
        enabled: (canAdd || canEdit) && canQueryDept,
    });
    const roleSelectOptions = useMemo(
        () => roleOptions.map((role) => ({ label: role.name, value: role.id })),
        [roleOptions]
    );
    const departmentSelectOptions = useMemo(
        () =>
            departmentOptions.map((department) => ({
                label: department.name,
                value: department.id,
            })),
        [departmentOptions]
    );
    const saveMutation = useUserSave();
    const deleteMutation = useUserDelete();
    const openCreateModal = () => {
        setEditing(null);
        form.resetFields();
        form.setFieldsValue({ status: 'enabled' });
        setModalVisible(true);
    };
    const openEditModal = (record: User.Item) => {
        setEditing(record);
        form.resetFields();
        form.setFieldsValue({
            id: record.id,
            username: record.username,
            nickname: record.nickname ?? undefined,
            phone: record.phone ?? undefined,
            email: record.email ?? undefined,
            status: record.status,
            department_id: record.department_id || undefined,
            role_ids: record.roles.map((r) => r.id),
        });
        setModalVisible(true);
    };
    const onDelete = (record: User.Item) => {
        dialog.confirm({
            title: `确认删除用户「${record.username}」吗？`,
            content: '删除后该用户将无法登录系统。此操作不可撤销。',
            okText: '确定删除',
            cancelText: '取消',
            okButtonProps: { danger: true },
            onOk: () => deleteMutation.mutate(record.id),
        });
    };
    const onFinish = (values: UserFormValues) => {
        const onSuccess = () => {
            setModalVisible(false);
        };
        if (editing) {
            const validated = validateForm(form, updateUserSchema, {
                ...values,
                department_id: values.department_id ?? '',
            });
            if (!validated) return;
            saveMutation.mutate(
                {
                    ...validated,
                    id: editing.id,
                    username: values.username,
                } as User.CreateDto & {
                    id?: string;
                },
                { onSuccess }
            );
            return;
        }
        const validated = validateForm(form, createUserSchema, values);
        if (!validated) return;
        saveMutation.mutate(validated, {
            onSuccess,
        });
    };
    const handlePageChange = (page: number, pageSize: number) => {
        setPagination({
            page,
            pageSize,
        });
    };
    if (!canQuery) {
        return (
            <PageContainer>
                <Result
                    status="403"
                    title="无权限"
                    subTitle="您没有查询用户列表的权限，请联系管理员"
                />
            </PageContainer>
        );
    }
    const columns: ColumnsType<User.Item> = [
        { title: '用户名', dataIndex: 'username', ellipsis: true },
        { title: '昵称', dataIndex: 'nickname', ellipsis: true },
        { title: '手机号', dataIndex: 'phone' },
        { title: '邮箱', dataIndex: 'email', ellipsis: true },
        {
            title: '部门',
            dataIndex: 'department_name',
            render: (value?: string) => value || '-',
        },
        {
            title: '角色',
            dataIndex: 'roles',
            render: (roles: User.Item['roles']) =>
                roles.map((r) => (
                    <StatusChip key={r.id} color="blue">
                        {r.name}
                    </StatusChip>
                )),
        },
        {
            title: '状态',
            dataIndex: 'status',
            render: (v: User.Status) => <StatusTag status={v} />,
        },
        {
            title: '操作',
            key: 'actions',
            width: 150,
            fixed: 'right' as const,
            render: (_, record) => {
                const isBuiltinAdmin = record.username === 'admin';
                return (
                    <div className="inline-flex items-center gap-2">
                        {canEdit && (
                            <Button
                                className="text-accent"
                                variant="ghost"
                                onPress={() => openEditModal(record)}
                                isDisabled={isBuiltinAdmin}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <Button
                                variant="danger-soft"
                                onPress={() => onDelete(record)}
                                isDisabled={isBuiltinAdmin}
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
                        <h2 className="m-0 text-lg font-semibold text-foreground">用户管理</h2>
                        <HelpTip title="维护用户资料、角色与账号状态" />
                    </div>
                    <div className="inline-flex flex-wrap items-center gap-2">
                        <SearchInput
                            allowClear
                            placeholder="用户名 / 昵称 / 手机 / 邮箱"
                            onChange={(e) => debouncedSearch(e.target.value)}
                            onSearch={doSearch}
                            className="w-full sm:w-[260px]"
                        />
                        {canAdd && <Button onPress={openCreateModal}>新建用户</Button>}
                    </div>
                </div>
            }
            footer={
                <div className="flex justify-end">
                    <Pagination
                        current={pagination.page}
                        pageSize={pagination.pageSize}
                        total={userPage?.total || 0}
                        showSizeChanger
                        showTotal={(total, range) => `${range[0]}-${range[1]} / 共 ${total} 条`}
                        onChange={handlePageChange}
                    />
                </div>
            }
        >
            <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
                <DataTable<User.Item>
                    rowKey="id"
                    columns={columns}
                    dataSource={userPage?.list || []}
                    loading={loadingUsers}
                    pagination={false}
                    size="middle"
                    scroll={{ x: 'max-content', y: tableScrollY }}
                />
            </div>

            <FormModal
                open={modalVisible}
                title={editing ? '编辑用户' : '新建用户'}
                okText="确定"
                cancelText="取消"
                onCancel={() => setModalVisible(false)}
                afterClose={() => {
                    setEditing(null);
                    form.resetFields();
                }}
                onOk={() => form.submit()}
                confirmLoading={saveMutation.isPending}
                destroyOnHidden
            >
                <Form<UserFormValues> form={form} onFinish={onFinish}>
                    <Field name="id" hidden>
                        <Input />
                    </Field>

                    <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                        <Field label="用户名" name="username" required>
                            <Input
                                placeholder="登录用户名"
                                disabled={!!editing}
                                maxLength={50}
                                autoComplete="username"
                                autoCapitalize="none"
                                autoCorrect="off"
                                spellCheck={false}
                            />
                        </Field>

                        <Field label="密码" name="password" required={!editing}>
                            <PasswordInput
                                placeholder={editing ? '留空则不修改密码' : '请输入密码'}
                                maxLength={100}
                                autoComplete="new-password"
                            />
                        </Field>

                        <Field label="昵称" name="nickname">
                            <Input placeholder="用户昵称" maxLength={100} autoComplete="nickname" />
                        </Field>

                        <Field label="状态" name="status" required>
                            <Select
                                options={[
                                    { value: 'enabled', label: '启用' },
                                    { value: 'disabled', label: '禁用' },
                                ]}
                            />
                        </Field>

                        <Field label="手机号" name="phone">
                            <Input
                                type="tel"
                                inputMode="tel"
                                autoComplete="tel"
                                placeholder="7–20 位数字，可包含 +、- 或空格"
                                maxLength={20}
                            />
                        </Field>

                        <Field label="邮箱" name="email">
                            <Input
                                type="email"
                                inputMode="email"
                                autoComplete="email"
                                spellCheck={false}
                                placeholder="电子邮箱"
                                maxLength={100}
                            />
                        </Field>
                    </div>

                    <Field label="部门" name="department_id">
                        <Select
                            allowClear
                            showSearch
                            placeholder={canQueryDept ? '选择部门' : '无部门查询权限'}
                            disabled={!canQueryDept}
                            options={departmentSelectOptions}
                        />
                    </Field>

                    <Field label="角色" name="role_ids" required>
                        <Select
                            mode="multiple"
                            allowClear={false}
                            showSearch
                            placeholder="选择角色"
                            disabled={editing?.username === 'admin'}
                            options={roleSelectOptions}
                        />
                    </Field>
                </Form>
            </FormModal>
        </PageContainer>
    );
};

export default SystemUserPage;
