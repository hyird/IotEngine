import { Button } from '@heroui/react/button';
import { Upload } from 'lucide-react';
import { HelpTip } from '@/components/help_tip';
import { Progress } from '@/components/ui/feedback';
import { DetailsList } from '@/components/ui/panel';
import { usePermissions } from '@/hooks/use_permission';
import { statusTag } from '../components/status_tag';
import { TaskHistory } from '../detail/task_history';
import type { Edge } from '../edge_node.types';
import { formatBytes } from '../logic/node_format';

export function FirmwareTab({
    detail,
    onFirmware,
}: {
    detail: Edge.Node;
    onFirmware: (node: Edge.Node) => void;
}) {
    const { has } = usePermissions();
    const canFirmware = has('iot:edge:firmware');
    return (
        <>
            <div className="flex items-center justify-between gap-3 mb-3">
                <HelpTip title="查看当前版本、刷写进度与历史升级记录" />
                {detail.enrollmentStatus === 'approved' &&
                    canFirmware &&
                    detail.capability.firmwareUpdate && (
                        <Button variant="danger-soft" onPress={() => onFirmware(detail)}>
                            <Upload size="1em" />
                            上传固件并刷写
                        </Button>
                    )}
            </div>
            <DetailsList
                bordered
                column={{ xs: 1, sm: 2 }}
                className="mb-3"
                items={[
                    {
                        key: 'currentVersion',
                        label: '当前版本',
                        children: detail.softwareVersion || '-',
                    },
                    {
                        key: 'upgradeState',
                        label: '升级状态',
                        children: detail.firmware.state ? statusTag(detail.firmware.state) : '-',
                    },
                    {
                        key: 'progress',
                        label: '当前进度',
                        span: 2,
                        children:
                            detail.firmware.state === 'accepted' ||
                            detail.firmware.state === 'running' ? (
                                <Progress
                                    percent={detail.firmware.progressPercent}
                                    status="active"
                                    format={(percent) =>
                                        `${percent ?? 0}% · ${formatBytes(detail.firmware.downloadedBytes)} / ${formatBytes(detail.firmware.totalBytes)}`
                                    }
                                />
                            ) : (
                                detail.firmware.message || '-'
                            ),
                    },
                ]}
            />
            <TaskHistory tasks={detail.tasks} firmware />
        </>
    );
}
