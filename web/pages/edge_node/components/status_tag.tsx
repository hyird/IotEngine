import { StatusChip } from '@/components/ui/status';

const statusLabels: Record<string, { color: string; text: string }> = {
    pending: { color: 'processing', text: '待处理' },
    approved: { color: 'success', text: '已批准' },
    rejected: { color: 'error', text: '已拒绝' },
    applied: { color: 'success', text: '已应用' },
    succeeded: { color: 'success', text: '成功' },
    accepted: { color: 'processing', text: '已接收' },
    running: { color: 'processing', text: '执行中' },
    failed: { color: 'error', text: '失败' },
    idle: { color: 'default', text: '未下发' },
};

export function statusTag(status: string) {
    const item = statusLabels[status] ?? { color: 'default', text: status || '-' };
    return <StatusChip color={item.color}>{item.text}</StatusChip>;
}
