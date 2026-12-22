import { UploadOutlined } from '@ant-design/icons';
import { Button, Descriptions, Flex, Progress } from 'antd';
import { HelpTip } from '@/components/help_tip';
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
            <Flex justify="space-between" align="center" gap={12} className="mb-3">
                <HelpTip title="查看当前版本、刷写进度与历史升级记录" />
                {detail.enrollmentStatus === 'approved' &&
                    canFirmware &&
                    detail.capability.firmwareUpdate && (
                        <Button danger icon={<UploadOutlined />} onClick={() => onFirmware(detail)}>
                            上传固件并刷写
                        </Button>
                    )}
            </Flex>
            <Descriptions
                bordered
                size="small"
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
                                    size="small"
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
