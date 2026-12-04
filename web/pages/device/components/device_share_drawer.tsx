import { DeleteOutlined } from '@ant-design/icons';
import {
    App,
    Button,
    Drawer,
    Form,
    Popconfirm,
    Select,
    Space,
    Table,
    Tag,
    Tooltip,
    Typography,
} from 'antd';
import type { ColumnsType } from 'antd/es/table';
import { useMemo } from 'react';
import { formatDateTime } from '@/utils/date_time';
import {
    useDeviceGroupShares,
    useDeviceGroupShareTargets,
    useDeviceShares,
    useDeviceShareTargets,
    useReplaceDeviceGroupShares,
    useReplaceDeviceShares,
} from '../device.service';
import type { Device } from '../device.types';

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

export interface DeviceShareDrawerProps {
    resource: {
        kind: 'device' | 'group';
        id: string;
        name: string;
    } | null;
    onClose: () => void;
}

export const DeviceShareDrawer = ({ resource, onClose }: DeviceShareDrawerProps) => {
    const { message } = App.useApp();
    const [form] = Form.useForm<DeviceShareFormValues>();
    const open = !!resource;
    const isGroup = resource?.kind === 'group';
    const deviceId = resource?.kind === 'device' ? resource.id : undefined;
    const groupId = resource?.kind === 'group' ? resource.id : undefined;
    const deviceShares = useDeviceShares(deviceId, {
        enabled: open && !isGroup,
    });
    const deviceTargets = useDeviceShareTargets(deviceId, {
        enabled: open && !isGroup,
    });
    const groupShares = useDeviceGroupShares(groupId, { enabled: open && isGroup });
    const groupTargets = useDeviceGroupShareTargets(groupId, { enabled: open && isGroup });
    const replaceDeviceShares = useReplaceDeviceShares();
    const replaceGroupShares = useReplaceDeviceGroupShares();
    const shares = (isGroup ? groupShares.data : deviceShares.data) ?? [];
    const targets = (isGroup ? groupTargets.data : deviceTargets.data) ?? [];
    const sharesLoading = isGroup ? groupShares.isLoading : deviceShares.isLoading;
    const targetsLoading = isGroup ? groupTargets.isLoading : deviceTargets.isLoading;
    const replacing = replaceDeviceShares.isPending || replaceGroupShares.isPending;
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
    const replace = (nextShares: Device.ReplaceSharesDto['shares'], onSuccess?: () => void) => {
        if (!resource) return;
        if (resource.kind === 'group') {
            replaceGroupShares.mutate(
                { groupId: resource.id, data: { shares: nextShares } },
                { onSuccess }
            );
            return;
        }
        replaceDeviceShares.mutate(
            { deviceId: resource.id, data: { shares: nextShares } },
            { onSuccess }
        );
    };
    const addOrUpdate = async () => {
        const values = await form.validateFields();
        const departmentIds = values.department_ids ?? [];
        const userIds = values.user_ids ?? [];
        if (departmentIds.length === 0 && userIds.length === 0) {
            message.warning('请至少选择一个部门或用户');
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
                    <Tag color="purple">部门</Tag>
                ) : (
                    <Tag color="blue">用户</Tag>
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
                return <Tag color={color}>{option?.label.split('：')[0] ?? value}</Tag>;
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
                        <Tag color="cyan">继承 · {share.source_group_name}</Tag>
                    </Tooltip>
                ) : (
                    <Tag>直接授权</Tag>
                ),
        },
        {
            title: '操作',
            key: 'actions',
            width: 104,
            render: (_, share) =>
                share.inherited ? (
                    <Typography.Text type="secondary">分组维护</Typography.Text>
                ) : (
                    <Popconfirm
                        title={`取消「${share.subject_name}」的分享？`}
                        okText="确认"
                        cancelText="取消"
                        onConfirm={() => removeShare(share)}
                    >
                        <Button type="link" danger icon={<DeleteOutlined />}>
                            移除
                        </Button>
                    </Popconfirm>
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
            width={760}
            onClose={onClose}
            destroyOnHidden
            afterOpenChange={(nextOpen) => {
                if (!nextOpen) form.resetFields();
            }}
        >
            <Space orientation="vertical" size="large" className="w-full">
                <Typography.Text type="secondary">
                    {isGroup
                        ? '权限覆盖本组及全部子分组，新增或移入的设备自动继承，移出后自动失效。分享对象只能查看设备或下发命令。'
                        : '分组继承权限在这里仅展示，必须回到来源分组修改；设备直接授权可独立新增、更新或移除，最终权限与继承权限取并集。'}
                </Typography.Text>
                <Form<DeviceShareFormValues>
                    form={form}
                    layout="vertical"
                    initialValues={{ department_ids: [], user_ids: [], access_level: 'view' }}
                >
                    <Form.Item label="部门" name="department_ids">
                        <Select
                            mode="multiple"
                            maxTagCount="responsive"
                            allowClear
                            showSearch
                            optionFilterProp="label"
                            placeholder="选择部门（可多选）"
                            options={departmentOptions}
                            loading={targetsLoading}
                        />
                    </Form.Item>
                    <Form.Item label="用户" name="user_ids">
                        <Select
                            mode="multiple"
                            maxTagCount="responsive"
                            allowClear
                            showSearch
                            optionFilterProp="label"
                            placeholder="选择用户（可多选）"
                            options={userOptions}
                            loading={targetsLoading}
                        />
                    </Form.Item>
                    <Form.Item label="访问级别" name="access_level">
                        <Select options={DEVICE_ACCESS_LEVEL_OPTIONS} />
                    </Form.Item>
                    <Form.Item className="!mb-0">
                        <Button type="primary" block loading={replacing} onClick={addOrUpdate}>
                            添加 / 更新分享
                        </Button>
                    </Form.Item>
                </Form>
                <Table<Device.ShareItem>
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
            </Space>
        </Drawer>
    );
};
