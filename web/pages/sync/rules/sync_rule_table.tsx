import { Button } from '@heroui/react/button';
import { Switch } from '@/components/ui/choice';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { useTableScrollY } from '@/hooks/use_table_scroll_y';
import { formatDateTime } from '@/utils/date_time';
import type { Sync } from '../sync.types';
import type { useRuleList } from './use_rule_list';

const SYNC_STATUS_TAGS: Record<Sync.SyncStatus, { color: string; label: string }> = {
    IDLE: { color: 'default', label: '等待变化' },
    SUBMITTED: { color: 'processing', label: '已提交' },
    FAILED: { color: 'error', label: '同步失败' },
};
const COMMAND_STATUS_TAGS: Record<Sync.CommandStatus, { color: string; label: string }> = {
    ACCEPTED: { color: 'processing', label: '命令已受理' },
    DISPATCHING: { color: 'processing', label: '命令下发中' },
    AWAITING_RESULT: { color: 'processing', label: '等待执行结果' },
    SUCCEEDED: { color: 'success', label: '写入成功' },
    REJECTED: { color: 'error', label: '命令被拒绝' },
    UNKNOWN: { color: 'warning', label: '结果未知' },
    READBACK_MISMATCH: { color: 'warning', label: '回读不一致' },
    FAILED: { color: 'error', label: '写入失败' },
};

function SyncStateCell({ rule }: { rule: Sync.RuleItem }) {
    const syncTag = SYNC_STATUS_TAGS[rule.sync_status] ?? {
        color: 'default',
        label: rule.sync_status,
    };
    const commandTag = rule.command_status
        ? (COMMAND_STATUS_TAGS[rule.command_status] ?? {
              color: 'default',
              label: rule.command_status,
          })
        : undefined;
    const detail = [rule.sync_error, rule.command_reason].filter(Boolean).join('；');
    return (
        <div className="flex max-w-[260px] flex-col gap-1">
            <div className="inline-flex flex-wrap items-center gap-1">
                <StatusChip color={syncTag.color} className="m-0">
                    {syncTag.label}
                </StatusChip>
                {rule.clamped && (
                    <Tooltip title="公式结果超出写入上下限，已截断后写入">
                        <StatusChip color="warning" className="m-0">
                            已限幅
                        </StatusChip>
                    </Tooltip>
                )}
                {commandTag && (
                    <Tooltip title={rule.command_id ? `命令 ID：${rule.command_id}` : undefined}>
                        <StatusChip color={commandTag.color} className="m-0">
                            {commandTag.label}
                        </StatusChip>
                    </Tooltip>
                )}
            </div>
            {detail && (
                <span className="truncate text-danger text-xs" title={detail}>
                    {detail}
                </span>
            )}
        </div>
    );
}

interface RuleTableProps {
    list: ReturnType<typeof useRuleList>;
    canEdit: boolean;
    canDelete: boolean;
    onEdit: (item: Sync.RuleItem) => void;
}

export function SyncRuleTable({ list, canEdit, canDelete, onEdit }: RuleTableProps) {
    const { containerRef: tableAreaRef, scrollY: tableScrollY } = useTableScrollY();
    const {
        query: { data, isLoading },
        toggleStatus,
        confirmDelete,
        togglingId,
    } = list;
    const columns: ColumnsType<Sync.RuleItem> = [
        { title: '名称', dataIndex: 'name', width: 160, ellipsis: true },
        {
            title: '源',
            key: 'source',
            width: 220,
            render: (_, rule) => `${rule.source_device_name}.${rule.source_point_name}`,
        },
        {
            title: '目标',
            key: 'target',
            width: 220,
            render: (_, rule) => `${rule.target_device_name}.${rule.target_point_name}`,
        },
        {
            title: '公式',
            dataIndex: 'expression',
            width: 160,
            ellipsis: true,
            render: (value: string) => <code>{value}</code>,
        },
        {
            title: '上下限',
            key: 'limits',
            width: 140,
            render: (_, rule) =>
                rule.lower_limit === undefined && rule.upper_limit === undefined
                    ? '不限'
                    : `${rule.lower_limit ?? '-∞'} ~ ${rule.upper_limit ?? '+∞'}`,
        },
        { title: '死区', dataIndex: 'deadband', width: 80 },
        {
            title: '启用',
            dataIndex: 'status',
            width: 80,
            render: (status: Sync.Status, rule) => (
                <Switch
                    aria-label="启用同步规则"
                    size="small"
                    checked={status === 'enabled'}
                    disabled={!canEdit}
                    loading={togglingId === rule.id}
                    onChange={(checked) => toggleStatus(rule, checked)}
                />
            ),
        },
        {
            title: '最后同步',
            key: 'last_synced',
            width: 220,
            render: (_, rule) => (
                <Tooltip
                    title={
                        rule.last_observed_at
                            ? `最近源值变化：${formatDateTime(rule.last_observed_at)}`
                            : undefined
                    }
                >
                    <div className="flex flex-col">
                        <span>
                            {rule.last_source_value ?? '--'} → {rule.last_target_value ?? '--'}
                        </span>
                        <span className="text-xs text-muted">
                            {formatDateTime(rule.last_synced_at)}
                        </span>
                    </div>
                </Tooltip>
            ),
        },
        {
            title: '状态',
            key: 'sync_status',
            width: 240,
            render: (_, rule) => <SyncStateCell rule={rule} />,
        },
        {
            title: '操作',
            key: 'actions',
            width: 130,
            fixed: 'right',
            render: (_, rule) => (
                <div className="inline-flex items-center">
                    {canEdit && (
                        <Button
                            className="text-accent"
                            variant="ghost"
                            onPress={() => onEdit(rule)}
                        >
                            编辑
                        </Button>
                    )}
                    {canDelete && (
                        <Button variant="danger-soft" onPress={() => confirmDelete(rule)}>
                            删除
                        </Button>
                    )}
                </div>
            ),
        },
    ];
    return (
        <div ref={tableAreaRef} className="min-h-0 flex-1 overflow-hidden">
            <DataTable<Sync.RuleItem>
                rowKey="id"
                columns={columns}
                dataSource={data?.list}
                loading={isLoading}
                pagination={false}
                size="middle"
                scroll={{ x: 'max-content', y: tableScrollY }}
            />
        </div>
    );
}
