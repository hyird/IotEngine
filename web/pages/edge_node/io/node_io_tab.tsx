import { Button } from '@heroui/react/button';
import { useContext, useState } from 'react';
import { HelpTip } from '@/components/help_tip';
import { LiveQueryError } from '@/components/live_query_error';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Notice } from '@/components/ui/feedback';
import { ConfirmAction, Tooltip } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { createUuid } from '@/utils/uuid';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import { useEdgeIo, useIoControl } from './io.service';

export function NodeIoTab({
    nodeId,
    enabled = true,
    canControl,
}: {
    nodeId: string;
    enabled?: boolean;
    canControl: boolean;
}) {
    const detailTableSticky = useContext(EdgeDetailTableStickyContext);
    const { data, error, connectionError, isLoading, isFetching, refetch } = useEdgeIo(
        nodeId,
        enabled
    );
    const control = useIoControl(nodeId);
    const [accepted, setAccepted] = useState<Record<string, string>>({});
    const columns: ColumnsType<Edge.IoChannel> = [
        {
            title: '通道',
            dataIndex: ['state', 'channel'],
            width: 100,
            render: (channel: string) => channel.toUpperCase(),
        },
        { title: '类型', dataIndex: ['state', 'kind'], width: 80 },
        {
            title: '状态',
            width: 130,
            render: (_, row) =>
                !row.state.available ? (
                    <StatusChip>不可用</StatusChip>
                ) : row.state.value === undefined ? (
                    '尚未上报'
                ) : row.state.kind === 'AI' ? (
                    `${row.state.value} mA`
                ) : (
                    <StatusChip color={row.state.value === '1' ? 'success' : 'default'}>
                        {row.state.kind === 'DO'
                            ? row.state.value === '1'
                                ? '开启'
                                : '关闭'
                            : row.state.value}
                    </StatusChip>
                ),
        },
        {
            title: '设备绑定',
            width: 190,
            render: (_, row) =>
                row.bindings.length ? (
                    row.bindings.map((binding) => binding.deviceName).join('、')
                ) : (
                    <span className="text-muted">未绑定</span>
                ),
        },
        {
            title: '控制',
            width: 150,
            render: (_, row) => {
                if (row.bindings.length) return <StatusChip>已绑定设备，只读</StatusChip>;
                if (row.state.kind !== 'DO') return '只读';
                const waiting = Boolean(
                    row.pending ||
                        (accepted[row.state.channel] &&
                            row.lastControl?.id !== accepted[row.state.channel])
                );
                const disabled =
                    !canControl ||
                    !data?.online ||
                    !data.current ||
                    !data.controlSupported ||
                    !row.state.available ||
                    !row.state.controllable ||
                    Boolean(connectionError || error) ||
                    isLoading ||
                    isFetching ||
                    control.isPending ||
                    waiting;
                return (
                    <ConfirmAction
                        title={`确认${row.state.value === '1' ? '关闭' : '开启'} ${row.state.channel.toUpperCase()}？`}
                        disabled={disabled}
                        onConfirm={async () => {
                            const result = await control.mutateAsync({
                                channel: row.state.channel,
                                value: row.state.value !== '1',
                                idempotencyKey: createUuid(),
                            });
                            setAccepted((current) => ({
                                ...current,
                                [row.state.channel]: result.id,
                            }));
                        }}
                    >
                        <Button
                            variant="outline"
                            size="sm"
                            isDisabled={disabled}
                            isPending={
                                (waiting && !row.lastControl?.uncertain) ||
                                (control.isPending &&
                                    control.variables?.channel === row.state.channel)
                            }
                        >
                            {row.lastControl?.uncertain
                                ? '结果待确认'
                                : row.state.value === '1'
                                  ? '关闭'
                                  : '开启'}
                        </Button>
                    </ConfirmAction>
                );
            },
        },
        {
            title: '最近操作',
            width: 220,
            render: (_, row) =>
                row.lastControl ? (
                    <Tooltip title={row.lastControl.message}>
                        <StatusChip
                            color={
                                row.lastControl.uncertain
                                    ? 'warning'
                                    : row.lastControl.status === 'succeeded'
                                      ? 'success'
                                      : row.lastControl.status === 'failed'
                                        ? 'error'
                                        : 'processing'
                            }
                        >
                            {row.lastControl.uncertain
                                ? '结果待确认'
                                : row.lastControl.status === 'succeeded'
                                  ? '执行成功'
                                  : row.lastControl.status === 'failed'
                                    ? '执行失败'
                                    : '等待执行结果'}
                        </StatusChip>
                        {row.lastControl.message}
                    </Tooltip>
                ) : (
                    '—'
                ),
        },
    ];
    return (
        <div className="flex flex-col gap-3">
            <LiveQueryError error={error ?? connectionError} retry={refetch} loading={isFetching} />
            {!data?.controlSupported && data && (
                <Notice
                    type="info"
                    showIcon
                    title="当前固件尚未提供节点 IO 实时状态与独立控制，请升级固件。"
                />
            )}
            {data && (!data.online || !data.current) && (
                <Notice
                    type="warning"
                    showIcon
                    title={
                        data.online
                            ? '等待当前会话的 IO 状态，暂不可控制。'
                            : '节点已离线，以下为最近状态。'
                    }
                />
            )}
            <div className="flex items-center gap-1.5">
                <span className="text-xs font-medium text-secondary">IO 通道</span>
                <HelpTip title="已绑定设备的通道仅可查看，请在设备页面操作。ECM30 模拟量以 mA 显示。" />
            </div>
            <DataTable
                rowKey={(row) => row.state.channel}
                size="small"
                loading={isLoading}
                columns={columns}
                dataSource={data?.channels}
                pagination={false}
                sticky={detailTableSticky}
                scroll={{ x: 'max-content' }}
            />
        </div>
    );
}
