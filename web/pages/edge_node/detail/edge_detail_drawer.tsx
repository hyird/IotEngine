import { ApartmentOutlined, CodeOutlined, EditOutlined } from '@ant-design/icons';
import { Button, Drawer, Space, Tooltip } from 'antd';
import { useState } from 'react';
import { LiveQueryError } from '@/components/live_query_error';
import { usePermissions } from '@/hooks/use_permission';
import type { Edge } from '../edge_node.types';
import { useEdgeDetail } from './detail.service';
import { EDGE_DETAIL_DRAWER_Z_INDEX } from './edge_detail_context';
import { EdgeDetailTabs, type EdgeTabActions } from './edge_detail_tabs';
import { EnrollmentActions } from './enrollment_actions';

export function EdgeDetailDrawer({
    selectedId,
    inventoryConnectionError,
    refetchInventory,
    onClose,
    onRename,
    onGroup,
    onTerminal,
    ...actions
}: EdgeTabActions & {
    selectedId?: string;
    inventoryConnectionError?: Error | null;
    refetchInventory: () => Promise<unknown>;
    onClose: () => void;
    onRename: (node: Edge.Node) => void;
    onGroup: (node: Edge.Node) => void;
    onTerminal: (node: Edge.Node) => void;
}) {
    const { has } = usePermissions();
    const canEdit = has('iot:edge:edit');
    const canTerminal = has('iot:edge:terminal');
    const [detailDrawerSize, setDetailDrawerSize] = useState(
        'clamp(min(640px, 100vw), 960px, 100vw)'
    );
    const {
        data: detail,
        isLoading: detailLoading,
        error: detailError,
        connectionError: detailConnectionError,
        refetch: retryDetail,
    } = useEdgeDetail(selectedId);
    const error = detailError ?? detailConnectionError;
    const showTerminal =
        detail?.enrollmentStatus === 'approved' && canTerminal && detail.capability.terminal;
    return (
        <Drawer
            open={Boolean(selectedId)}
            zIndex={EDGE_DETAIL_DRAWER_Z_INDEX}
            onClose={onClose}
            title={
                detail
                    ? `${detail.name || detail.hostname || '边缘节点'} · ${detail.imei}`
                    : '边缘节点详情'
            }
            extra={
                detail && (canEdit || showTerminal) ? (
                    <Space wrap>
                        {canEdit && (
                            <>
                                <Button icon={<EditOutlined />} onClick={() => onRename(detail)}>
                                    修改名称
                                </Button>
                                <Button
                                    icon={<ApartmentOutlined />}
                                    onClick={() => onGroup(detail)}
                                >
                                    设置分组
                                </Button>
                            </>
                        )}
                        {showTerminal && (
                            <Tooltip title={detail.status.online ? '打开 Web 终端' : '节点离线'}>
                                <span>
                                    <Button
                                        icon={<CodeOutlined />}
                                        disabled={!detail.status.online}
                                        onClick={() => onTerminal(detail)}
                                    >
                                        Web 终端
                                    </Button>
                                </span>
                            </Tooltip>
                        )}
                    </Space>
                ) : null
            }
            footer={
                detail?.enrollmentStatus === 'pending' && canEdit ? (
                    <EnrollmentActions detail={detail} onClose={onClose} />
                ) : undefined
            }
            size={detailDrawerSize}
            resizable={{
                onResize: (size) => {
                    const percent = Math.min(100, Math.max(0, (size / window.innerWidth) * 100));
                    setDetailDrawerSize(`clamp(min(640px, 100vw), ${percent}vw, 100vw)`);
                },
            }}
            loading={detailLoading}
            classNames={{
                title: 'min-w-0 truncate',
                extra: 'max-w-full max-sm:w-full',
                body: 'edge-node-detail-body',
            }}
            styles={{
                header: { flexWrap: 'wrap', gap: 8 },
                body: {
                    display: 'flex',
                    flexDirection: 'column',
                    minHeight: 0,
                    minWidth: 0,
                    overflow: 'clip',
                },
            }}
        >
            {detail ? (
                <EdgeDetailTabs
                    key={detail.id}
                    detail={detail}
                    {...actions}
                    detailError={error}
                    retryDetail={retryDetail}
                    inventoryConnectionError={inventoryConnectionError}
                    refetchInventory={refetchInventory}
                />
            ) : (
                <LiveQueryError
                    error={error ?? inventoryConnectionError}
                    retry={error ? retryDetail : refetchInventory}
                    loading={detailLoading}
                />
            )}
        </Drawer>
    );
}
