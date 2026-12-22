import { Button } from '@heroui/react/button';
import { useMemo, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { StatusTag } from '@/components/status_tag';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { dialog } from '@/components/ui/dialog';
import { Field, Form } from '@/components/ui/form';
import { SearchInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Select } from '@/components/ui/select';
import { StatusChip } from '@/components/ui/status';
import { useDebounceFn } from '@/hooks/use_debounce_fn';
import { usePermission } from '@/hooks/use_permission';
import { useDeviceOptions } from '../../device/device.service';
import {
    useAlertApplyTemplate,
    useAlertRuleBatchDelete,
    useAlertRuleDelete,
    useAlertRuleList,
    useAlertRuleSave,
    useAlertTemplateDelete,
    useAlertTemplateList,
    useAlertTemplateLoader,
    useAlertTemplateSave,
} from '../alert.service';
import type { Alert } from '../alert.types';
import { AlertRuleFormModal } from './rule_form_modal';
import { AlertTemplateFormModal } from './template_form_modal';

export const SEVERITY_OPTIONS = [
    { label: '全部级别', value: '' },
    { label: '严重', value: 'critical' },
    { label: '警告', value: 'warning' },
    { label: '信息', value: 'info' },
];
export const STATUS_OPTIONS = [
    { label: '全部状态', value: '' },
    { label: '活跃', value: 'active' },
    { label: '已确认', value: 'acknowledged' },
    { label: '已恢复', value: 'resolved' },
];
export const SEVERITY_COLORS: Record<string, string> = {
    critical: 'red',
    warning: 'orange',
    info: 'blue',
};
export const STATUS_COLORS: Record<string, string> = {
    active: 'error',
    acknowledged: 'warning',
    resolved: 'success',
};
export const STATUS_LABELS: Record<string, string> = {
    active: '活跃',
    acknowledged: '已确认',
    resolved: '已恢复',
};
export const SEVERITY_LABELS: Record<string, string> = {
    critical: '严重',
    warning: '警告',
    info: '信息',
};
// ==================== 规则配置弹窗（规则 + 模板上下布局）====================
export function RuleConfigModal({ open, onClose }: { open: boolean; onClose: () => void }) {
    // ---- 规则状态 ----
    const [ruleKeyword, setRuleKeyword] = useState('');
    const [ruleSeverity, setRuleSeverity] = useState('');
    const [rulePagination, setRulePagination] = useState({ page: 1, pageSize: 5 });
    const [ruleFormVisible, setRuleFormVisible] = useState(false);
    const [ruleEditing, setRuleEditing] = useState<Alert.RuleItem | null>(null);
    const [ruleSelectedKeys, setRuleSelectedKeys] = useState<string[]>([]);
    // ---- 模板状态 ----
    const [tplPagination, setTplPagination] = useState({ page: 1, pageSize: 5 });
    const [tplFormVisible, setTplFormVisible] = useState(false);
    const [tplEditing, setTplEditing] = useState<Alert.TemplateItem | null>(null);
    const [tplEditingDetail, setTplEditingDetail] = useState<Alert.TemplateDetail | null>(null);
    const [applyingTemplate, setApplyingTemplate] = useState<Alert.TemplateItem | null>(null);
    const [applyModalOpen, setApplyModalOpen] = useState(false);
    const [selectedDeviceIds, setSelectedDeviceIds] = useState<string[]>([]);

    const canAdd = usePermission('iot:alert:add');
    const canEdit = usePermission('iot:alert:edit');
    const canDelete = usePermission('iot:alert:delete');
    // ---- 规则数据 ----
    const doRuleSearch = (value: string) => {
        setRuleKeyword(value);
        setRulePagination((prev) => ({ ...prev, page: 1 }));
    };
    const { run: debouncedRuleSearch } = useDebounceFn(doRuleSearch, 300);
    const { data: rulePage, isLoading: ruleLoading } = useAlertRuleList(
        {
            page: rulePagination.page,
            pageSize: rulePagination.pageSize,
            keyword: ruleKeyword || undefined,
            severity: ruleSeverity || undefined,
        },
        { enabled: open }
    );
    const ruleSaveMutation = useAlertRuleSave();
    const ruleDeleteMutation = useAlertRuleDelete();
    const ruleBatchDeleteMutation = useAlertRuleBatchDelete();
    // ---- 模板数据 ----
    const { data: templatePage, isLoading: tplLoading } = useAlertTemplateList(
        {
            page: tplPagination.page,
            pageSize: tplPagination.pageSize,
        },
        { enabled: open }
    );
    const tplSaveMutation = useAlertTemplateSave();
    const loadTemplate = useAlertTemplateLoader();
    const tplDeleteMutation = useAlertTemplateDelete();
    const applyMutation = useAlertApplyTemplate();
    // ---- 规则操作 ----
    const openRuleCreate = () => {
        setRuleEditing(null);
        setRuleFormVisible(true);
    };
    const openRuleEdit = (record: Alert.RuleItem) => {
        setRuleEditing(record);
        setRuleFormVisible(true);
    };
    const onRuleDelete = (record: Alert.RuleItem) => {
        dialog.confirm({
            title: `确认删除规则「${record.name}」吗？`,
            content: '删除后该规则将停止告警检测。此操作不可撤销。',
            okText: '确定删除',
            okButtonProps: { danger: true },
            onOk: () => ruleDeleteMutation.mutate(record.id),
        });
    };
    const onRuleBatchDelete = () => {
        if (ruleSelectedKeys.length === 0) return;
        dialog.confirm({
            title: '批量删除',
            content: `确认删除选中的 ${ruleSelectedKeys.length} 条规则？此操作不可撤销。`,
            okText: '确定删除',
            okButtonProps: { danger: true },
            onOk: () =>
                ruleBatchDeleteMutation.mutate(ruleSelectedKeys, {
                    onSuccess: () => setRuleSelectedKeys([]),
                }),
        });
    };
    // ---- 模板操作 ----
    const openTplCreate = () => {
        setTplEditing(null);
        setTplEditingDetail(null);
        setTplFormVisible(true);
    };
    const openTplEdit = async (record: Alert.TemplateItem) => {
        try {
            const detail = await loadTemplate(record.id);
            setTplEditing(record);
            setTplEditingDetail(detail);
            setTplFormVisible(true);
        } catch {
            // 请求层统一显示错误。
        }
    };
    const onTplDelete = (record: Alert.TemplateItem) => {
        dialog.confirm({
            title: `确认删除模板「${record.name}」吗？`,
            content: '此操作不可撤销。',
            okText: '确定删除',
            okButtonProps: { danger: true },
            onOk: () => tplDeleteMutation.mutate(record.id),
        });
    };
    const openApplyModal = (record: Alert.TemplateItem) => {
        setApplyingTemplate(record);
        setSelectedDeviceIds([]);
        setApplyModalOpen(true);
    };
    const onApply = () => {
        if (!applyingTemplate || selectedDeviceIds.length === 0) return;
        applyMutation.mutate(
            { template_id: applyingTemplate.id, device_ids: selectedDeviceIds },
            {
                onSuccess: () => {
                    setApplyModalOpen(false);
                },
            }
        );
    };
    // ---- 表格列定义 ----
    const ruleColumns: ColumnsType<Alert.RuleItem> = [
        { title: '规则名称', dataIndex: 'name', ellipsis: true },
        { title: '关联设备', dataIndex: 'device_name', ellipsis: true },
        {
            title: '严重级别',
            dataIndex: 'severity',
            width: 100,
            render: (v: Alert.Severity) => (
                <StatusChip color={SEVERITY_COLORS[v]}>{SEVERITY_LABELS[v] || v}</StatusChip>
            ),
        },
        {
            title: '条件数',
            dataIndex: 'conditions',
            width: 80,
            render: (conditions: Alert.Condition[]) => conditions?.length ?? 0,
        },
        {
            title: '逻辑',
            dataIndex: 'logic',
            width: 80,
            render: (v: string) => <StatusChip>{v === 'and' ? '全部满足' : '任一满足'}</StatusChip>,
        },
        {
            title: '状态',
            dataIndex: 'status',
            width: 80,
            render: (v: 'enabled' | 'disabled') => <StatusTag status={v} />,
        },
        {
            title: '操作',
            key: 'actions',
            width: 150,
            fixed: 'right' as const,
            render: (_, record) => (
                <div className="inline-flex items-center gap-2">
                    {canEdit && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() => openRuleEdit(record)}
                        >
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button variant="danger-soft" onPress={() => onRuleDelete(record)}>
                            删除
                        </Button>
                    )}
                </div>
            ),
        },
    ];
    const tplColumns: ColumnsType<Alert.TemplateItem> = [
        { title: '模板名称', dataIndex: 'name', ellipsis: true },
        {
            title: '设备类型',
            dataIndex: 'config_name',
            width: 140,
            render: (v: string, record) =>
                v ? (
                    <span>
                        {v}
                        <StatusChip className="ml-1" variant="filled">
                            {record.protocol_type}
                        </StatusChip>
                    </span>
                ) : (
                    '-'
                ),
        },
        { title: '分类', dataIndex: 'category', width: 100 },
        {
            title: '严重级别',
            dataIndex: 'severity',
            width: 100,
            render: (v: Alert.Severity) => (
                <StatusChip color={SEVERITY_COLORS[v]}>{SEVERITY_LABELS[v] || v}</StatusChip>
            ),
        },
        {
            title: '操作',
            key: 'actions',
            width: 200,
            fixed: 'right' as const,
            render: (_, record) => (
                <div className="inline-flex items-center gap-2">
                    {canAdd && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() => openApplyModal(record)}
                        >
                            应用
                        </Button>
                    )}
                    {canEdit && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() => openTplEdit(record)}
                        >
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button variant="danger-soft" onPress={() => onTplDelete(record)}>
                            删除
                        </Button>
                    )}
                </div>
            ),
        },
    ];
    return (
        <FormModal
            open={open}
            title="规则配置"
            onCancel={onClose}
            footer={null}
            width="min(1040px, 95vw)"
            styles={{ container: { maxHeight: '88dvh' } }}
            destroyOnHidden
        >
            {/* ---- 规则模板 ---- */}
            <div className="flex items-center justify-between flex-wrap gap-2 mb-2">
                <span className="font-medium text-base">规则模板</span>
                {canAdd && <Button onPress={openTplCreate}>新建模板</Button>}
            </div>
            <DataTable<Alert.TemplateItem>
                rowKey="id"
                columns={tplColumns}
                dataSource={templatePage?.list || []}
                loading={tplLoading}
                pagination={{
                    current: tplPagination.page,
                    pageSize: tplPagination.pageSize,
                    total: templatePage?.total || 0,
                    showSizeChanger: true,
                    showTotal: (total, range) => `${range[0]}-${range[1]} / 共 ${total} 条`,
                }}
                onChange={(p) =>
                    setTplPagination({ page: p.current || 1, pageSize: p.pageSize || 5 })
                }
                size="small"
                scroll={{ x: 'max-content' }}
            />

            <SectionDivider className="my-3" />

            {/* ---- 告警规则 ---- */}
            <div className="flex items-center justify-between flex-wrap gap-2 mb-2">
                <div className="inline-flex flex-wrap items-center gap-2">
                    <span className="font-medium text-base">告警规则</span>
                    <SearchInput
                        allowClear
                        placeholder="规则名称 / 备注"
                        onChange={(e) => debouncedRuleSearch(e.target.value)}
                        onSearch={doRuleSearch}
                        className="w-[200px]"
                    />
                    <Select
                        value={ruleSeverity}
                        onChange={(v) => {
                            setRuleSeverity(v);
                            setRulePagination((prev) => ({ ...prev, page: 1 }));
                        }}
                        options={SEVERITY_OPTIONS}
                        aria-label="告警级别"
                        className="w-[120px]"
                    />
                </div>
                <div className="inline-flex items-center gap-2">
                    {canDelete && ruleSelectedKeys.length > 0 && (
                        <Button
                            variant="danger-soft"
                            onPress={onRuleBatchDelete}
                            isPending={ruleBatchDeleteMutation.isPending}
                        >
                            批量删除 ({ruleSelectedKeys.length})
                        </Button>
                    )}
                    {canAdd && <Button onPress={openRuleCreate}>新建规则</Button>}
                </div>
            </div>
            <DataTable<Alert.RuleItem>
                rowKey="id"
                columns={ruleColumns}
                dataSource={rulePage?.list || []}
                loading={ruleLoading}
                rowSelection={
                    canDelete
                        ? {
                              selectedRowKeys: ruleSelectedKeys,
                              onChange: (keys) => setRuleSelectedKeys(keys as string[]),
                          }
                        : undefined
                }
                pagination={{
                    current: rulePagination.page,
                    pageSize: rulePagination.pageSize,
                    total: rulePage?.total || 0,
                    showSizeChanger: true,
                    showTotal: (total, range) => `${range[0]}-${range[1]} / 共 ${total} 条`,
                }}
                onChange={(p) =>
                    setRulePagination({ page: p.current || 1, pageSize: p.pageSize || 5 })
                }
                size="small"
                scroll={{ x: 'max-content' }}
            />

            {/* 子弹窗 */}
            <AlertRuleFormModal
                open={ruleFormVisible}
                editing={ruleEditing}
                saveMutation={ruleSaveMutation}
                onClose={() => setRuleFormVisible(false)}
                afterClose={() => setRuleEditing(null)}
            />
            <AlertTemplateFormModal
                open={tplFormVisible}
                editing={tplEditing}
                editingDetail={tplEditingDetail}
                saveMutation={tplSaveMutation}
                onClose={() => setTplFormVisible(false)}
                afterClose={() => {
                    setTplEditing(null);
                    setTplEditingDetail(null);
                }}
            />
            <ApplyTemplateModal
                open={applyModalOpen}
                templateName={applyingTemplate?.name ?? ''}
                selectedDeviceIds={selectedDeviceIds}
                onDeviceIdsChange={setSelectedDeviceIds}
                onOk={onApply}
                onCancel={() => setApplyModalOpen(false)}
                afterClose={() => {
                    setApplyingTemplate(null);
                    setSelectedDeviceIds([]);
                }}
                loading={applyMutation.isPending}
            />
        </FormModal>
    );
}
// ==================== 应用模板弹窗 ====================
function ApplyTemplateModal({
    open,
    templateName,
    selectedDeviceIds,
    onDeviceIdsChange,
    onOk,
    onCancel,
    afterClose,
    loading,
}: {
    open: boolean;
    templateName: string;
    selectedDeviceIds: string[];
    onDeviceIdsChange: (ids: string[]) => void;
    onOk: () => void;
    onCancel: () => void;
    afterClose?: () => void;
    loading: boolean;
}) {
    const { data: deviceOptionsData } = useDeviceOptions({ enabled: open });
    const deviceOptions = useMemo(
        () => (deviceOptionsData ?? []).map((d) => ({ label: d.name, value: d.id })),
        [deviceOptionsData]
    );
    return (
        <FormModal
            open={open}
            title={`应用模板「${templateName}」`}
            onCancel={onCancel}
            afterClose={afterClose}
            onOk={onOk}
            confirmLoading={loading}
            okButtonProps={{ disabled: selectedDeviceIds.length === 0 }}
            destroyOnHidden
        >
            <Form>
                <Field
                    label="目标设备"
                    required
                    extra={
                        selectedDeviceIds.length > 0
                            ? `已选择 ${selectedDeviceIds.length} 个设备`
                            : undefined
                    }
                >
                    <Select
                        mode="multiple"
                        value={selectedDeviceIds}
                        onChange={onDeviceIdsChange}
                        options={deviceOptions}
                        showSearch
                        placeholder="搜索并选择设备"
                        className="w-full"
                    />
                </Field>
            </Form>
        </FormModal>
    );
}
