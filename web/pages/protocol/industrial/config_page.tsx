import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { useState } from 'react';
import { EmptyState } from '@/components/ui/feedback';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { DEVICE_TYPE_BASIC_DEFAULTS } from '../shared/device_type.defaults';
import { PointCard, ProtocolPointsCards } from '../shared/point_cards';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import { IndustrialTypeModal } from './device_type_modal';
import { industrialConfigSchema } from './industrial.schema';
import type { IndustrialConfig, IndustrialPoint, IndustrialProtocol } from './industrial.types';
import { IndustrialPointModal } from './point_modal';

const EMPTY_INDUSTRIAL_POINTS: IndustrialPoint[] = [];
export default function IndustrialConfigPage({ protocol }: { protocol: IndustrialProtocol }) {
    const shell = useProtocolConfigShell(protocol);
    const { activeType: active, canEdit, saveMutation: save, types } = shell;

    const config = active?.config;
    const [typeOpen, setTypeOpen] = useState(false);
    const [editingType, setEditingType] = useState<ProtocolConfigItem<IndustrialProtocol>>();
    const [pointOpen, setPointOpen] = useState(false);
    const [pointSeed, setPointSeed] = useState<IndustrialPoint>();
    const [pointTypeId, setPointTypeId] = useState<string>();
    const label =
        protocol === 'MC' ? '三菱 MC / SLMP' : protocol === 'FINS' ? '欧姆龙 FINS' : 'DL/T645';
    const openType = (item?: ProtocolConfigItem<IndustrialProtocol>) => {
        setEditingType(item);
        setTypeOpen(true);
    };

    const saveConfig = async (next: IndustrialConfig, item = active) => {
        if (!item) return false;
        const validation = industrialConfigSchema(protocol).safeParse(next);
        if (!validation.success) {
            toast.danger(validation.error.issues[0].message);
            return false;
        }
        await save.mutateAsync({ id: item.id, protocol, config: next });
        return true;
    };

    const openPoint = (point?: IndustrialPoint) => {
        setPointTypeId(active?.id);
        setPointSeed(point);
        setPointOpen(true);
    };

    const writableCount = config?.points.filter((point) => point.writable).length ?? 0;

    return (
        <ProtocolConfigLayout
            shell={shell}
            title={`${label}配置`}
            typeSummary={(item) => `${item.config.points?.length ?? 0}个点位`}
            onCreateType={() => openType()}
            onEditType={openType}
            heading={
                <div className="inline-flex flex-wrap items-center gap-1">
                    <span>点位配置</span>
                    <StatusChip>
                        {protocol === 'MC'
                            ? `${config?.connection.frame ?? '3E'} 帧`
                            : protocol === 'DLT645'
                              ? `DL/T645-${config?.connection.version ?? '2007'}`
                              : 'FINS/TCP'}
                    </StatusChip>
                    <StatusChip>
                        间隔 {config?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}s
                    </StatusChip>
                    <StatusChip color="blue">{config?.points.length ?? 0} 个点位</StatusChip>
                    {writableCount > 0 && (
                        <StatusChip color="orange">{writableCount} 个可写</StatusChip>
                    )}
                </div>
            }
            actions={canEdit && <Button onPress={() => openPoint()}>新增点位</Button>}
            body={(editDerived) => (
                <ProtocolPointsCards<IndustrialPoint>
                    shell={shell}
                    nativeKey="points"
                    editDerived={editDerived}
                    nativePoints={config?.points ?? EMPTY_INDUSTRIAL_POINTS}
                    minItemWidth={240}
                    empty={<EmptyState description="暂无点位，点击右上角新增点位" />}
                    renderNative={(point, dragHandle) => (
                        <PointCard
                            name={point.name}
                            subtitle={
                                protocol === 'DLT645'
                                    ? `数据标识 ${point.identifier}`
                                    : `地址 ${point.area}${point.address}${protocol === 'FINS' && point.dataType === 'BOOL' ? `.${point.bit ?? 0}` : ''}`
                            }
                            dragHandle={dragHandle}
                            actions={
                                canEdit && (
                                    <>
                                        <Button
                                            className="text-accent"
                                            variant="ghost"
                                            size="sm"
                                            onPress={() => openPoint(point)}
                                        >
                                            编辑
                                        </Button>
                                        <ConfirmAction
                                            title="删除此点位？"
                                            onConfirm={() =>
                                                config &&
                                                saveConfig({
                                                    ...config,
                                                    points: config.points.filter(
                                                        (item) => item.id !== point.id
                                                    ),
                                                })
                                            }
                                        >
                                            <Button variant="danger-soft" size="sm">
                                                删除
                                            </Button>
                                        </ConfirmAction>
                                    </>
                                )
                            }
                            tags={
                                <>
                                    <StatusChip color="geekblue">{point.dataType}</StatusChip>
                                    {point.writable ? (
                                        <StatusChip color="orange">读写</StatusChip>
                                    ) : (
                                        <StatusChip>只读</StatusChip>
                                    )}
                                    {point.unit ? <StatusChip>{point.unit}</StatusChip> : null}
                                    {protocol === 'DLT645' ? (
                                        <StatusChip>{point.length} 字节</StatusChip>
                                    ) : null}
                                </>
                            }
                            note={protocol === 'DLT645' ? undefined : `点位标识 ${point.id}`}
                        />
                    )}
                />
            )}
        >
            <IndustrialTypeModal
                protocol={protocol}
                label={label}
                open={typeOpen}
                current={editingType}
                save={save}
                onCancel={() => setTypeOpen(false)}
                afterClose={() => setEditingType(undefined)}
            />
            <IndustrialPointModal
                protocol={protocol}
                identifierLength={config?.connection.version === '1997' ? 4 : 8}
                open={pointOpen}
                target={types.find((item) => item.id === pointTypeId)}
                pointSeed={pointSeed}
                saving={save.isPending}
                saveConfig={saveConfig}
                onCancel={() => setPointOpen(false)}
                afterClose={() => {
                    setPointSeed(undefined);
                    setPointTypeId(undefined);
                }}
            />
        </ProtocolConfigLayout>
    );
}
