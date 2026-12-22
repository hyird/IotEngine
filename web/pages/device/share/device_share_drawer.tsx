import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { Trash2 } from 'lucide-react';
import { useMemo } from 'react';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Drawer } from '@/components/ui/dialog';
import { Field, Form, useForm } from '@/components/ui/form';
import { ConfirmAction, Tooltip } from '@/components/ui/popover';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { formatDateTime } from '@/utils/date_time';
import type { Device } from '../device.types';
import { useDeviceSharing } from './share.service';

const DEVICE_ACCESS_LEVEL_OPTIONS: Array<{
    value: Device.ShareAccessLevel;
    label: string;
}> = [
    { value: 'view', label: '只读：查看设备与遥测' },
    { value: 'operate', label: '操作：只读 + 下发命令' },
];

interface DeviceShareFormValues {
    department_ids?: string[];
    user_ids?: string[];
    access_level: Device.ShareAccessLevel;
}

interface DeviceShareDrawerProps {
    resource: Parameters<typeof useDeviceSharing>[0];
    onClose: () => void;
}

export const DeviceShareDrawer = ({ resource, onClose }: DeviceShareDrawerProps) => {
    const [form] = useForm<DeviceShareFormValues>();
    const open = !!resource;
    const isGroup = resource?.kind === 'group';
    const { shares, targets, sharesLoading, targetsLoading, replacing, replace } =
        useDeviceSharing(resource);
    const departmentOptions = useMemo(
        () =>
            targets
                .filter((target) => target.subject_type === 'department')
                .map((target) => ({ label: target.subject_name, value: target.subject_id })),
        [targets]
    );
    const userOptions = useMemo(
        () =>
            targets
                .filter((target) => target.subject_type === 'user')
                .map((target) => ({ label: target.subject_name, value: target.subject_id })),
        [targets]
    );
    const addOrUpdate = async () => {
        const values = await form.validateFields();
        const departmentIds = values.department_ids ?? [];
        const userIds = values.user_ids ?? [];
        if (departmentIds.length === 0 && userIds.length === 0) {
            toast.warning('请至少选择一个部门或用户');
            return;
        }
        const nextShares = new Map<string, Device.ReplaceSharesDto['shares'][number]>();
        for (const share of shares) {
            if (share.inherited) continue;
            nextShares.set(`${share.subject_type}:${share.subject_id}`, {
                subject_type: share.subject_type,
                subject_id: share.subject_id,
                access_level: share.access_level,
            });
        }
        for (const subjectId of departmentIds) {
            nextShares.set(`department:${subjectId}`, {
                subject_type: 'department',
                subject_id: subjectId,
                access_level: values.access_level,
            });
        }
        for (const subjectId of userIds) {
            nextShares.set(`user:${subjectId}`, {
                subject_type: 'user',
                subject_id: subjectId,
                access_level: values.access_level,
            });
        }
        replace([...nextShares.values()], () => {
            form.setFieldsValue({ department_ids: [], user_ids: [] });
        });
    };
    const removeShare = (share: Device.ShareItem) => {
        replace(
            shares
                .filter((item) => !item.inherited && item.id !== share.id)
                .map((item) => ({
                    subject_type: item.subject_type,
                    subject_id: item.subject_id,
                    access_level: item.access_level,
                }))
        );
    };
    const columns: ColumnsType<Device.ShareItem> = [
        {
            title: '类型',
            dataIndex: 'subject_type',
            width: 82,
            render: (value: Device.ShareItem['subject_type']) =>
                value === 'department' ? (
                    <StatusChip color="purple">部门</StatusChip>
                ) : (
                    <StatusChip color="blue">用户</StatusChip>
                ),
        },
        { title: '分享对象', dataIndex: 'subject_name', ellipsis: true },
        {
            title: '访问级别',
            dataIndex: 'access_level',
            width: 104,
            render: (value: Device.ShareAccessLevel) => {
                const option = DEVICE_ACCESS_LEVEL_OPTIONS.find((item) => item.value === value);
                const color = value === 'operate' ? 'orange' : 'blue';
                return (
                    <StatusChip color={color}>{option?.label.split('：')[0] ?? value}</StatusChip>
                );
            },
        },
        {
            title: '更新时间',
            dataIndex: 'updated_at',
            width: 176,
            render: (value?: string) => formatDateTime(value),
        },
        {
            title: '来源',
            key: 'source',
            width: 150,
            render: (_, share) =>
                share.inherited ? (
                    <Tooltip title={`只能在设备分组「${share.source_group_name}」中修改`}>
                        <StatusChip color="cyan">继承 · {share.source_group_name}</StatusChip>
                    </Tooltip>
                ) : (
                    <StatusChip>直接授权</StatusChip>
                ),
        },
        {
            title: '操作',
            key: 'actions',
            width: 104,
            render: (_, share) =>
                share.inherited ? (
                    <span className="text-muted">分组维护</span>
                ) : (
                    <ConfirmAction
                        title={`取消「${share.subject_name}」的分享？`}
                        okText="确认"
                        cancelText="取消"
                        onConfirm={() => removeShare(share)}
                    >
                        <Button variant="danger-soft">
                            <Trash2 size="1em" />
                            移除
                        </Button>
                    </ConfirmAction>
                ),
        },
    ];
    return (
        <Drawer
            open={open}
            title={
                resource
                    ? `${resource.kind === 'group' ? '设备分组分享' : '设备分享'}：${resource.name}`
                    : '分享'
            }
            placement="right"
            size={760}
            onClose={onClose}
            destroyOnHidden
            afterOpenChange={(nextOpen) => {
                if (!nextOpen) form.resetFields();
            }}
        >
            <div className="flex flex-col gap-6 w-full">
                <span className="text-muted">
                    {isGroup
                        ? '权限覆盖本组及全部子分组，新增或移入的设备自动继承，移出后自动失效。分享对象只能查看设备或下发命令。'
                        : '分组继承权限在这里仅展示，必须回到来源分组修改；设备直接授权可独立新增、更新或移除，最终权限与继承权限取并集。'}
                </span>
                <Form<DeviceShareFormValues>
                    form={form}
                    initialValues={{ department_ids: [], user_ids: [], access_level: 'view' }}
                >
                    <Field label="部门" name="department_ids">
                        <Select
                            mode="multiple"
                            allowClear
                            showSearch
                            placeholder="选择部门（可多选）"
                            options={departmentOptions}
                            loading={targetsLoading}
                        />
                    </Field>
                    <Field label="用户" name="user_ids">
                        <Select
                            mode="multiple"
                            allowClear
                            showSearch
                            placeholder="选择用户（可多选）"
                            options={userOptions}
                            loading={targetsLoading}
                        />
                    </Field>
                    <Field label="访问级别" name="access_level">
                        <Select options={DEVICE_ACCESS_LEVEL_OPTIONS} />
                    </Field>
                    <Field className="!mb-0">
                        <Button fullWidth isPending={replacing} onPress={addOrUpdate}>
                            添加 / 更新分享
                        </Button>
                    </Field>
                </Form>
                <DataTable<Device.ShareItem>
                    rowKey={(share) => `${share.source_type ?? 'device'}:${share.id}`}
                    columns={columns}
                    dataSource={shares}
                    loading={sharesLoading}
                    pagination={false}
                    size="middle"
                    scroll={{ x: 'max-content' }}
                    locale={{
                        emptyText: isGroup ? '当前分组暂无分享记录' : '当前设备暂无分享记录',
                    }}
                />
            </div>
        </Drawer>
    );
};
