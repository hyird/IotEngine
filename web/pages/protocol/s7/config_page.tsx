import { Button } from '@heroui/react/button';
import { type ReactNode, useMemo, useState } from 'react';
import { EmptyState } from '@/components/ui/feedback';
import { Panel } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import { normalizeGroupName } from '@/utils/group_key';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { DEVICE_TYPE_BASIC_DEFAULTS } from '../shared/device_type.defaults';
import { ProtocolPointsCards } from '../shared/point_cards';
import { countPointGroups } from '../shared/point_groups';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import {
    bitOnlyAreaTypes,
    getAreaAddressRangeText,
    getDataTypeSize,
    normalizeAreaTypeForPlcModel,
    normalizeS7DataType,
    supportsS7Decimals,
} from './area';
import { AreaModal } from './area_modal';
import {
    getConnectionFormValues,
    getConnectionModeLabel,
    getConnectionTypeLabel,
} from './connection';
import { S7DeviceTypeModal } from './device_type_modal';
import type { S7Area, S7AreaType } from './s7.types';

const EMPTY_S7_AREAS: S7Area[] = [];

/**
 * S7 协议配置页面
 * 布局：左侧设备类型列表 + 右侧数据区配置
 */
const S7ConfigPage = () => {
    const shell = useProtocolConfigShell('S7');
    const { activeType, canAdd, canEdit, canDelete, saveMutation } = shell;
    const activeTypeId = activeType?.id;
    const [deviceTypeModalOpen, setDeviceTypeModalOpen] = useState(false);
    const [editingDeviceTypeItem, setEditingDeviceTypeItem] = useState<ProtocolConfigItem<'S7'>>();
    const [areaModalOpen, setAreaModalOpen] = useState(false);
    const [editingAreaId, setEditingAreaId] = useState<string | null>(null);
    const activeConfig = activeType?.config ?? null;
    const activeAreas = activeConfig?.areas ?? EMPTY_S7_AREAS;
    const areaGroupCount = useMemo(() => countPointGroups(activeAreas), [activeAreas]);
    const areaGroupNames = useMemo(
        () =>
            Array.from(
                new Set(activeAreas.map((area) => normalizeGroupName(area.group)).filter(Boolean))
            ),
        [activeAreas]
    );
    const activeConnectionPreset = activeConfig
        ? getConnectionFormValues(activeConfig.plcModel, activeConfig.connection)
        : null;
    const activeConnectionMode = activeConnectionPreset?.connectionMode;
    const renderAreaCard = (area: S7Area, dragHandle: ReactNode) => {
        const displayArea =
            normalizeAreaTypeForPlcModel(activeConfig?.plcModel, area.area) ?? area.area;
        const displayDataType = normalizeS7DataType(area.dataType);
        const addressRange = getAreaAddressRangeText({ ...area, area: displayArea });
        const canShowDecimals = supportsS7Decimals(displayDataType);
        const areaLocationLabel =
            displayArea === 'DB'
                ? `DB ${area.dbNumber ?? '-'}`
                : displayArea === 'V'
                  ? 'V 区'
                  : `${displayArea} 区`;
        return (
            <Panel
                size="small"
                hoverable
                className="h-full border-separator shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 12 } }}
            >
                <div className="flex items-start justify-between gap-3 mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-foreground">
                            {area.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-muted">
                            起始 {addressRange.start} · 结束 {addressRange.end}
                        </div>
                    </div>
                    <div className="inline-flex items-center gap-1 shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                className="text-accent"
                                size="sm"
                                variant="ghost"
                                onPress={() => {
                                    setEditingAreaId(area.id);
                                    setAreaModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <ConfirmAction
                                title="确认删除该数据区？"
                                onConfirm={async () => {
                                    if (!activeTypeId || !activeConfig) return;
                                    await saveMutation.mutateAsync({
                                        id: activeTypeId,
                                        protocol: 'S7',
                                        config: {
                                            ...activeConfig,
                                            areas: activeAreas.filter(
                                                (item) => item.id !== area.id
                                            ),
                                        },
                                    });
                                }}
                            >
                                <Button size="sm" variant="danger-soft">
                                    删除
                                </Button>
                            </ConfirmAction>
                        )}
                    </div>
                </div>

                <div className="inline-flex flex-wrap items-center gap-1.5 mb-2">
                    <StatusChip color="blue">{displayArea}</StatusChip>
                    <StatusChip color="geekblue">{displayDataType}</StatusChip>
                    <StatusChip>{areaLocationLabel}</StatusChip>
                    <StatusChip>{area.size} 字节</StatusChip>
                    {area.writable ? (
                        <StatusChip color="orange">可写</StatusChip>
                    ) : (
                        <StatusChip>只读</StatusChip>
                    )}
                    {area.unit ? <StatusChip>{area.unit}</StatusChip> : null}
                    {canShowDecimals && typeof area.decimals === 'number' ? (
                        <StatusChip>小数位数 {area.decimals}</StatusChip>
                    ) : null}
                    {displayDataType === 'BOOL' && typeof area.startBit === 'number' ? (
                        <StatusChip>位 {area.startBit}</StatusChip>
                    ) : null}
                </div>

                {area.remark ? (
                    <div className="text-xs leading-5 text-muted">{area.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-muted">暂无备注</div>
                )}
            </Panel>
        );
    };
    const openDeviceTypeModal = (item?: ProtocolConfigItem<'S7'>) => {
        setEditingDeviceTypeItem(item);
        setDeviceTypeModalOpen(true);
    };
    const editingArea = activeConfig?.areas.find((area) => area.id === editingAreaId);
    const editingAreaInitialValue = useMemo(
        () =>
            editingArea
                ? {
                      ...editingArea,
                      area:
                          normalizeAreaTypeForPlcModel(activeConfig?.plcModel, editingArea.area) ??
                          editingArea.area,
                      dataType: bitOnlyAreaTypes.includes(editingArea.area as S7AreaType)
                          ? ('BOOL' as const)
                          : editingArea.area === 'CT' || editingArea.area === 'TM'
                            ? ('UINT16' as const)
                            : normalizeS7DataType(editingArea.dataType),
                      size: bitOnlyAreaTypes.includes(editingArea.area as S7AreaType)
                          ? 1
                          : editingArea.area === 'CT' || editingArea.area === 'TM'
                            ? getDataTypeSize('UINT16')
                            : editingArea.size,
                      dbNumber:
                          normalizeAreaTypeForPlcModel(activeConfig?.plcModel, editingArea.area) ===
                          'V'
                              ? undefined
                              : editingArea.dbNumber,
                      startBit: editingArea.startBit,
                  }
                : undefined,
        [activeConfig?.plcModel, editingArea]
    );
    return (
        <ProtocolConfigLayout
            shell={shell}
            title="S7配置"
            typeSummary={(item) => `${item.config.areas?.length || 0}个数据区`}
            onCreateType={() => openDeviceTypeModal()}
            onEditType={openDeviceTypeModal}
            heading={
                <div className="inline-flex flex-wrap items-center gap-2">
                    <span>数据区配置</span>
                    {activeType?.enabled ? (
                        <StatusChip color="green">启用</StatusChip>
                    ) : (
                        <StatusChip color="red">禁用</StatusChip>
                    )}
                    <StatusChip color={activeConnectionMode === 'TSAP' ? 'cyan' : 'blue'}>
                        {getConnectionModeLabel(activeConnectionMode)}
                    </StatusChip>
                    <StatusChip color="geekblue">{activeAreas.length} 个数据区</StatusChip>
                    <StatusChip color="purple">{areaGroupCount} 个分组</StatusChip>
                    {activeConnectionMode === 'TSAP' ? (
                        <StatusChip>
                            TSAP {activeConnectionPreset?.localTSAP ?? '0100'} /{' '}
                            {activeConnectionPreset?.remoteTSAP ?? '0100'}
                        </StatusChip>
                    ) : (
                        <>
                            <StatusChip color="blue">
                                {getConnectionTypeLabel(activeConfig?.connection?.connectionType)}
                            </StatusChip>
                            <StatusChip>
                                Rack {activeConnectionPreset?.rack ?? 0} / Slot{' '}
                                {activeConnectionPreset?.slot ?? 1}
                            </StatusChip>
                        </>
                    )}
                    <StatusChip>
                        读取间隔{' '}
                        {activeConfig?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}s
                    </StatusChip>
                </div>
            }
            actions={
                canAdd && (
                    <Button
                        onPress={() => {
                            setEditingAreaId(null);
                            setAreaModalOpen(true);
                        }}
                    >
                        新增数据区
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards
                    shell={shell}
                    nativeKey="areas"
                    nativePoints={activeAreas}
                    renderNative={renderAreaCard}
                    editDerived={editDerived}
                    minItemWidth={320}
                    empty={<EmptyState description="暂无数据区，点击右上角新增数据区" />}
                />
            )}
        >
            <S7DeviceTypeModal
                open={deviceTypeModalOpen}
                current={editingDeviceTypeItem}
                saveMutation={saveMutation}
                onCancel={() => setDeviceTypeModalOpen(false)}
                afterClose={() => setEditingDeviceTypeItem(undefined)}
            />
            <AreaModal
                open={areaModalOpen}
                mode={editingArea ? 'edit' : 'create'}
                initialValue={editingAreaInitialValue}
                plcModel={activeConfig?.plcModel}
                groupOptions={areaGroupNames}
                saving={saveMutation.isPending}
                onCancel={() => setAreaModalOpen(false)}
                afterClose={() => setEditingAreaId(null)}
                visible={!editingArea || activeConfig?.pointVisibility?.[editingArea.id] !== false}
                onSubmit={async (value, visible) => {
                    if (!activeTypeId || !activeConfig) return;
                    const nextAreas = activeConfig.areas.some((area) => area.id === value.id)
                        ? activeConfig.areas.map((area) => (area.id === value.id ? value : area))
                        : [...activeConfig.areas, value];
                    await saveMutation.mutateAsync({
                        id: activeTypeId,
                        protocol: 'S7',
                        config: {
                            ...activeConfig,
                            areas: nextAreas,
                            pointVisibility: {
                                ...activeConfig.pointVisibility,
                                [value.id]: visible,
                            },
                        },
                    });
                    setAreaModalOpen(false);
                }}
            />
        </ProtocolConfigLayout>
    );
};

export default S7ConfigPage;
