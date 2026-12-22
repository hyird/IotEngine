import { Button } from '@heroui/react/button';
import { RefreshCw } from 'lucide-react';
import { HelpTip } from '@/components/help_tip';
import { DetailsList } from '@/components/ui/panel';
import { statusTag } from '../components/status_tag';
import type { Edge } from '../edge_node.types';
import { formatConfigVersions, validConfigTimestamp } from '../logic/node_format';
import { useDeviceConfigSyncMutation } from './detail.service';

export function EdgeConfig({ detail, canConfig }: { detail: Edge.Node; canConfig: boolean }) {
    const deviceConfigSync = useDeviceConfigSyncMutation();
    const { config } = detail.status;
    return (
        <>
            <div className="flex items-center justify-between gap-3 mb-3">
                <HelpTip title="查看平台目标版本与节点实际应用版本" />
                {detail.enrollmentStatus === 'approved' &&
                    canConfig &&
                    detail.capability.deviceConfig && (
                        <Button
                            variant="outline"
                            isPending={
                                deviceConfigSync.isPending &&
                                deviceConfigSync.variables === detail.id
                            }
                            onPress={() => deviceConfigSync.mutate(detail.id)}
                        >
                            <RefreshCw size="1em" />
                            同步设备配置
                        </Button>
                    )}
            </div>
            <DetailsList
                bordered
                column={{ xs: 1, sm: 2 }}
                items={[
                    {
                        key: 'state',
                        label: '状态',
                        children: statusTag(config.state),
                    },
                    {
                        key: 'versions',
                        label: '配置版本',
                        children: (
                            <span className="tabular-nums">
                                {formatConfigVersions(config.activeVersion, config.desiredVersion)}
                            </span>
                        ),
                    },
                    {
                        key: 'activeVersion',
                        label: '节点已应用版本',
                        children: (
                            <span className="tabular-nums">
                                {validConfigTimestamp(config.activeVersion)
                                    ? config.activeVersion
                                    : '-'}
                            </span>
                        ),
                    },
                    {
                        key: 'desiredVersion',
                        label: '平台目标版本',
                        children: (
                            <span className="tabular-nums">
                                {validConfigTimestamp(config.desiredVersion)
                                    ? config.desiredVersion
                                    : '-'}
                            </span>
                        ),
                    },
                    {
                        key: 'message',
                        label: '结果',
                        span: 2,
                        children: config.message || '-',
                    },
                ]}
            />
        </>
    );
}
