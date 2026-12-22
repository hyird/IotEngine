import { useContext } from 'react';
import { type ColumnsType, DataTable } from '@/components/ui/data_table';
import { Progress } from '@/components/ui/feedback';
import { formatDateTime } from '@/utils/date_time';
import { statusTag } from '../components/status_tag';
import { EdgeDetailTableStickyContext } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import { formatBytes } from '../logic/node_format';

const taskColumns: ColumnsType<Edge.Task> = [
    { title: '类型', dataIndex: 'taskType' },
    { title: '状态', dataIndex: 'status', render: statusTag },
    {
        title: '进度',
        width: 220,
        render: (_, item) =>
            item.taskType === 'firmware' ? (
                <Progress
                    percent={item.progressPercent}
                    status={
                        item.status === 'failed'
                            ? 'exception'
                            : item.status === 'succeeded'
                              ? 'success'
                              : 'active'
                    }
                    format={(percent) =>
                        `${percent ?? 0}% · ${formatBytes(item.downloadedBytes)} / ${formatBytes(item.totalBytes)}`
                    }
                />
            ) : (
                '-'
            ),
    },
    { title: '结果', dataIndex: 'message', render: (value) => value || '-' },
    {
        title: '创建时间',
        dataIndex: 'createdAt',
        render: (value) => formatDateTime(value),
    },
];

export function TaskHistory({
    tasks,
    firmware = false,
}: {
    tasks?: Edge.Task[];
    firmware?: boolean;
}) {
    const sticky = useContext(EdgeDetailTableStickyContext);
    return (
        <DataTable
            rowKey="id"
            size="small"
            pagination={false}
            columns={taskColumns}
            dataSource={tasks?.filter((item) => (item.taskType === 'firmware') === firmware)}
            sticky={sticky}
            scroll={{ x: 'max-content' }}
            locale={{ emptyText: firmware ? '暂无固件升级记录' : '暂无任务记录' }}
        />
    );
}
