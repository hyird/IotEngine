import { Button } from '@heroui/react/button';
import { useState } from 'react';
import { EmptyState, Notice } from '@/components/ui/feedback';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { useProtocolConfigIdByName } from '../protocol.service';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { PointCard, ProtocolPointsCards } from '../shared/point_cards';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import { ExternalIoTypeModal } from './device_type_modal';
import type { ExternalIoPoint } from './external_io.types';
import { externalIoAvailableChannels, useExternalIoModels } from './hardware.service';
import { ExternalIoPointModal } from './point_modal';

export default function ExternalIoConfigPage() {
    const shell = useProtocolConfigShell('ExternalIO');
    const idByName = useProtocolConfigIdByName('ExternalIO');
    const [open, setOpen] = useState(false);
    const [pointOpen, setPointOpen] = useState(false);
    const {
        data: hardwareModels = [],
        isLoading: loadingModels,
        error: modelsError,
        refetch: refetchHardware,
    } = useExternalIoModels(shell.canQuery);
    const [editing, setEditing] = useState<ProtocolConfigItem<'ExternalIO'>>();
    const [pointTypeId, setPointTypeId] = useState<string>();
    const [pointSeed, setPointSeed] = useState<ExternalIoPoint>();
    const config = shell.activeType?.config;
    const points = config?.points ?? [];
    const hardware = hardwareModels.find((item) => item.model === config?.edgeNodeModel);
    const pointType = shell.types.find((item) => item.id === pointTypeId);
    const show = (item?: ProtocolConfigItem<'ExternalIO'>) => {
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
        target: ProtocolConfigItem<'ExternalIO'>,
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
                <div className="inline-flex flex-wrap items-center gap-2">
                    <span>点位配置</span>
                    <StatusChip>{config?.edgeNodeModel ?? '未选择型号'}</StatusChip>
                    {hardware &&
                        ['DI', 'DO', 'AI'].map((kind) => (
                            <StatusChip key={kind}>
                                {kind}{' '}
                                {
                                    hardware.channels.filter((channel) => channel.kind === kind)
                                        .length
                                }{' '}
                                路
                            </StatusChip>
                        ))}
                </div>
            }
            actions={
                shell.canEdit && (
                    <Button
                        isDisabled={
                            !externalIoAvailableChannels(hardware, points).length ||
                            shell.saveMutation.isPending
                        }
                        onPress={() => showPoint()}
                    >
                        新增点位
                    </Button>
                )
            }
            body={(editDerived) => (
                <div className="space-y-4">
                    {modelsError && (
                        <Notice
                            type="error"
                            showIcon
                            title="边缘节点型号加载失败"
                            action={
                                <Button
                                    variant="outline"
                                    size="sm"
                                    onPress={() => void refetchHardware()}
                                >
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
                        empty={<EmptyState description="暂无点位，点击右上角新增点位" />}
                        renderNative={(point, dragHandle) => (
                            <PointCard
                                name={point.name}
                                subtitle={`物理通道 ${point.channel.toUpperCase()}`}
                                dragHandle={dragHandle}
                                actions={
                                    shell.canEdit && (
                                        <>
                                            <Button
                                                className="text-accent"
                                                variant="ghost"
                                                size="sm"
                                                isDisabled={
                                                    !hardware || shell.saveMutation.isPending
                                                }
                                                onPress={() => showPoint(point)}
                                            >
                                                编辑
                                            </Button>
                                            <ConfirmAction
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
                                                    variant="danger-soft"
                                                    size="sm"
                                                    isDisabled={shell.saveMutation.isPending}
                                                >
                                                    删除
                                                </Button>
                                            </ConfirmAction>
                                        </>
                                    )
                                }
                                tags={
                                    <>
                                        <StatusChip color="blue">{point.kind}</StatusChip>
                                        {point.kind === 'DO' ? (
                                            <StatusChip color="orange">读写</StatusChip>
                                        ) : (
                                            <StatusChip>只读</StatusChip>
                                        )}
                                        {point.kind === 'AI' ? (
                                            <StatusChip>{point.unit || 'uA'}</StatusChip>
                                        ) : null}
                                        {point.visible === false ? (
                                            <StatusChip>隐藏</StatusChip>
                                        ) : null}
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
                onSuccess={(name) => shell.selectType(editing?.id ?? idByName(name))}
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
