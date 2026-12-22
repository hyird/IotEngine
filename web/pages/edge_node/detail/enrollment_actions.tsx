import { Button } from '@heroui/react/button';
import { Check, Trash2 } from 'lucide-react';
import { dialog } from '@/components/ui/dialog';
import type { Edge } from '../edge_node.types';
import { useEdgeDeleteMutation, useEnrollmentMutation } from './detail.service';
import { EDGE_ACTION_MODAL_Z_INDEX } from './edge_detail_context';

export function EnrollmentActions({ detail, onClose }: { detail: Edge.Node; onClose: () => void }) {
    const enrollment = useEnrollmentMutation();
    const edgeDelete = useEdgeDeleteMutation();
    const approveEnrollment = (node: Edge.Node) => {
        dialog.confirm({
            zIndex: EDGE_ACTION_MODAL_Z_INDEX,
            title: `批准 IMEI ${node.imei} 注册？`,
            content: '批准后当前连接会立即转为已批准会话，节点将上报能力并自动同步当前设备配置。',
            onOk: () =>
                enrollment.mutateAsync({
                    id: node.id,
                    status: 'approved',
                    name: node.name || node.hostname,
                }),
        });
    };

    const deleteEnrollment = (node: Edge.Node) => {
        dialog.confirm({
            zIndex: EDGE_ACTION_MODAL_Z_INDEX,
            title: `删除 IMEI ${node.imei} 的注册申请？`,
            content: '删除后当前连接会断开；节点再次连接时会重新进入待处理状态。',
            okButtonProps: { danger: true },
            okText: '删除',
            onOk: () =>
                edgeDelete.mutateAsync(node.id).then(() => {
                    onClose();
                }),
        });
    };
    return (
        <div className="flex justify-end gap-2">
            <Button
                variant="danger-soft"
                isPending={edgeDelete.isPending && edgeDelete.variables === detail.id}
                onPress={() => deleteEnrollment(detail)}
            >
                <Trash2 size="1em" />
                删除注册申请
            </Button>
            <Button
                isPending={enrollment.isPending && enrollment.variables?.id === detail.id}
                onPress={() => approveEnrollment(detail)}
            >
                <Check size="1em" />
                批准注册
            </Button>
        </div>
    );
}
