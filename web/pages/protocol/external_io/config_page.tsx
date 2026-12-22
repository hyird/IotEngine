import { Alert, Button, Empty, Popconfirm, Space, Tag } from 'antd';
import { useState } from 'react';
import type { ExternalIoPoint, Protocol } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { PointCard, ProtocolPointsCards } from '../shared/point_cards';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import { ExternalIoTypeModal } from './device_type_modal';
import { externalIoAvailableChannels, useExternalIoModels } from './hardware.service';
import { ExternalIoPointModal } from './point_modal';

export default function ExternalIoConfigPage() {
    const shell = useProtocolConfigShell('ExternalIO');
    const [open, setOpen] = useState(false);
    const [pointOpen, setPointOpen] = useState(false);
    const {
        data: hardwareModels = [],
        isLoading: loadingModels,
        error: modelsError,
        refetch: refetchHardware,
    } = useExternalIoModels(shell.canQuery);
    const [editing, setEditing] = useState<Protocol.ItemFor<'ExternalIO'>>();
    const [pointTypeId, setPointTypeId] = useState<string>();
    const [pointSeed, setPointSeed] = useState<ExternalIoPoint>();
    const config = shell.activeType?.config;
    const points = config?.points ?? [];
    const hardware = hardwareModels.find((item) => item.model === config?.edgeNodeModel);
    const pointType = shell.types.find((item) => item.id === pointTypeId);
    const show = (item?: Protocol.ItemFor<'ExternalIO'>) => {
        setEditing(item);
        setOpen(true);
    };

    const showPoint = (point?: ExternalIoPoint) => {
        if (!shell.activeType) return;
        const channels = externalIoAvailableChannels(hardware, points, point?.id);
        if (!channels.length) return;
        setPointTypeId(shell.activeType.id);
        setPointSeed(point);
        setPointOpen(true);
    };

    const savePoints = async (
        target: Protocol.ItemFor<'ExternalIO'>,
        nextPoints: ExternalIoPoint[]
    ) => {
        await shell.saveMutation.mutateAsync({
            id: target.id,
            config: { ...target.config, points: nextPoints },
        });
    };

    return (
        <ProtocolConfigLayout
            shell={shell}
            title="外部 IO 配置"
            typeSummary={(item) =>
                `${item.config.edgeNodeModel ?? '未选择型号'} · ${item.config.points?.length ?? 0} 个点位`
            }
            onCreateType={() => show()}
            onEditType={show}
            heading={
                <Space wrap>
                    <span>点位配置</span>
                    <Tag>{config?.edgeNodeModel ?? '未选择型号'}</Tag>
                    {hardware &&
                        ['DI', 'DO', 'AI'].map((kind) => (
                            <Tag key={kind}>
                                {kind}{' '}
                                {
                                    hardware.channels.filter((channel) => channel.kind === kind)
                                        .length
                                }{' '}
                                路
                            </Tag>
                        ))}
                </Space>
            }
            actions={
                shell.canEdit && (
                    <Button
                        type="primary"
                        disabled={
                            !externalIoAvailableChannels(hardware, points).length ||
                            shell.saveMutation.isPending
                        }
                        onClick={() => showPoint()}
                    >
                        新增点位
                    </Button>
                )
            }
            body={(editDerived) => (
                <div className="space-y-4">
                    {modelsError && (
                        <Alert
                            type="error"
                            showIcon
                            title="边缘节点型号加载失败"
                            action={
                                <Button size="small" onClick={() => void refetchHardware()}>
                                    重试
                                </Button>
                            }
                        />
                    )}
                    <ProtocolPointsCards<ExternalIoPoint>
                        shell={shell}
                        nativeKey="points"
                        editDerived={editDerived}
                        nativePoints={points}
                        minItemWidth={240}
                        empty={<Empty description="暂无点位，点击右上角新增点位" />}
                        renderNative={(point, dragHandle) => (
                            <PointCard
                                name={point.name}
                                subtitle={`物理通道 ${point.channel.toUpperCase()}`}
                                dragHandle={dragHandle}
                                actions={
                                    shell.canEdit && (
                                        <>
                                            <Button
                                                type="link"
                                                size="small"
                                                disabled={!hardware || shell.saveMutation.isPending}
                                                onClick={() => showPoint(point)}
                                            >
                                                编辑
                                            </Button>
                                            <Popconfirm
                                                title="删除此点位？"
                                                onConfirm={() =>
                                                    shell.activeType &&
                                                    savePoints(
                                                        shell.activeType,
                                                        points.filter(
                                                            (item) => item.id !== point.id
                                                        )
                                                    )
                                                }
                                            >
                                                <Button
                                                    type="link"
                                                    size="small"
                                                    danger
                                                    disabled={shell.saveMutation.isPending}
                                                >
                                                    删除
                                                </Button>
                                            </Popconfirm>
                                        </>
                                    )
                                }
                                tags={
                                    <>
                                        <Tag color="blue">{point.kind}</Tag>
                                        {point.kind === 'DO' ? (
                                            <Tag color="orange">读写</Tag>
                                        ) : (
                                            <Tag>只读</Tag>
                                        )}
                                        {point.kind === 'AI' ? (
                                            <Tag>{point.unit || 'uA'}</Tag>
                                        ) : null}
                                        {point.visible === false ? <Tag>隐藏</Tag> : null}
                                    </>
                                }
                            />
                        )}
                    />
                </div>
            )}
        >
            <ExternalIoTypeModal
                open={open}
                editing={editing}
                hardwareModels={hardwareModels}
                loadingModels={loadingModels}
                modelsError={modelsError}
                saveMutation={shell.saveMutation}
                onCancel={() => setOpen(false)}
                afterClose={() => setEditing(undefined)}
                onSuccess={async (name) => {
                    const refreshed = await shell.refetch();
                    shell.selectType(
                        editing?.id ?? refreshed.data?.find((item) => item.name === name)?.id
                    );
                }}
            />
            <ExternalIoPointModal
                open={pointOpen}
                pointType={pointType}
                pointSeed={pointSeed}
                hardwareModels={hardwareModels}
                saving={shell.saveMutation.isPending}
                savePoints={savePoints}
                onCancel={() => setPointOpen(false)}
                afterClose={() => {
                    setPointTypeId(undefined);
                    setPointSeed(undefined);
                }}
            />
        </ProtocolConfigLayout>
    );
}
