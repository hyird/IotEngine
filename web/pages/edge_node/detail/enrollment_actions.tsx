import { CheckOutlined, DeleteOutlined } from '@ant-design/icons';
import { App, Button, Flex } from 'antd';
import type { Edge } from '../edge_node.types';
import { useEdgeDeleteMutation, useEnrollmentMutation } from './detail.service';
import { EDGE_ACTION_MODAL_Z_INDEX } from './edge_detail_context';

export function EnrollmentActions({ detail, onClose }: { detail: Edge.Node; onClose: () => void }) {
    const { modal } = App.useApp();
    const enrollment = useEnrollmentMutation();
    const edgeDelete = useEdgeDeleteMutation();
    const approveEnrollment = (node: Edge.Node) => {
        modal.confirm({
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
        modal.confirm({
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
        <Flex justify="end" gap={8}>
            <Button
                danger
                icon={<DeleteOutlined />}
                loading={edgeDelete.isPending && edgeDelete.variables === detail.id}
                onClick={() => deleteEnrollment(detail)}
            >
                删除注册申请
            </Button>
            <Button
                type="primary"
                icon={<CheckOutlined />}
                loading={enrollment.isPending && enrollment.variables?.id === detail.id}
                onClick={() => approveEnrollment(detail)}
            >
                批准注册
            </Button>
        </Flex>
    );
}
