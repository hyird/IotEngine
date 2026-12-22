import { Button, Card, Empty, Flex, Popconfirm, Space, Tag } from 'antd';
import { type ReactNode, useMemo, useState } from 'react';
import { normalizeGroupName } from '@/utils/group_key';
import { DEVICE_TYPE_BASIC_DEFAULTS, type Protocol, type S7 } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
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

const EMPTY_S7_AREAS: S7.Area[] = [];

/**
 * S7 协议配置页面
 * 布局：左侧设备类型列表 + 右侧数据区配置
 */
const S7ConfigPage = () => {
    const shell = useProtocolConfigShell('S7');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, refetch } = shell;
    const activeTypeId = activeType?.id;
    const [deviceTypeModalOpen, setDeviceTypeModalOpen] = useState(false);
    const [editingDeviceTypeItem, setEditingDeviceTypeItem] = useState<Protocol.ItemFor<'S7'>>();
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
    const renderAreaCard = (area: S7.Area, dragHandle: ReactNode) => {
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
            <Card
                size="small"
                hoverable
                className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 12 } }}
            >
                <Flex justify="space-between" gap={12} align="start" className="mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-slate-800">
                            {area.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-slate-400">
                            起始 {addressRange.start} · 结束 {addressRange.end}
                        </div>
                    </div>
                    <Space size={4} className="shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                size="small"
                                type="link"
                                onClick={() => {
                                    setEditingAreaId(area.id);
                                    setAreaModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <Popconfirm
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
                                    await refetch();
                                }}
                            >
                                <Button size="small" danger type="link">
                                    删除
                                </Button>
                            </Popconfirm>
                        )}
                    </Space>
                </Flex>

                <Space size={6} wrap className="mb-2">
                    <Tag color="blue">{displayArea}</Tag>
                    <Tag color="geekblue">{displayDataType}</Tag>
                    <Tag>{areaLocationLabel}</Tag>
                    <Tag>{area.size} 字节</Tag>
                    {area.writable ? <Tag color="orange">可写</Tag> : <Tag>只读</Tag>}
                    {area.unit ? <Tag>{area.unit}</Tag> : null}
                    {canShowDecimals && typeof area.decimals === 'number' ? (
                        <Tag>小数位数 {area.decimals}</Tag>
                    ) : null}
                    {displayDataType === 'BOOL' && typeof area.startBit === 'number' ? (
                        <Tag>位 {area.startBit}</Tag>
                    ) : null}
                </Space>

                {area.remark ? (
                    <div className="text-xs leading-5 text-slate-500">{area.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-slate-400">暂无备注</div>
                )}
            </Card>
        );
    };
    const openDeviceTypeModal = (item?: Protocol.ItemFor<'S7'>) => {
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
                      dataType: bitOnlyAreaTypes.includes(editingArea.area as S7.AreaType)
                          ? ('BOOL' as const)
                          : editingArea.area === 'CT' || editingArea.area === 'TM'
                            ? ('UINT16' as const)
                            : normalizeS7DataType(editingArea.dataType),
                      size: bitOnlyAreaTypes.includes(editingArea.area as S7.AreaType)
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
                <Space wrap>
                    <span>数据区配置</span>
                    {activeType?.enabled ? (
                        <Tag color="green">启用</Tag>
                    ) : (
                        <Tag color="red">禁用</Tag>
                    )}
                    <Tag color={activeConnectionMode === 'TSAP' ? 'cyan' : 'blue'}>
                        {getConnectionModeLabel(activeConnectionMode)}
                    </Tag>
                    <Tag color="geekblue">{activeAreas.length} 个数据区</Tag>
                    <Tag color="purple">{areaGroupCount} 个分组</Tag>
                    {activeConnectionMode === 'TSAP' ? (
                        <Tag>
                            TSAP {activeConnectionPreset?.localTSAP ?? '0100'} /{' '}
                            {activeConnectionPreset?.remoteTSAP ?? '0100'}
                        </Tag>
                    ) : (
                        <>
                            <Tag color="blue">
                                {getConnectionTypeLabel(activeConfig?.connection?.connectionType)}
                            </Tag>
                            <Tag>
                                Rack {activeConnectionPreset?.rack ?? 0} / Slot{' '}
                                {activeConnectionPreset?.slot ?? 1}
                            </Tag>
                        </>
                    )}
                    <Tag>
                        读取间隔{' '}
                        {activeConfig?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}s
                    </Tag>
                </Space>
            }
            actions={
                canAdd && (
                    <Button
                        type="primary"
                        onClick={() => {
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
                    empty={<Empty description="暂无数据区，点击右上角新增数据区" />}
                />
            )}
        >
            <S7DeviceTypeModal
                open={deviceTypeModalOpen}
                current={editingDeviceTypeItem}
                saveMutation={saveMutation}
                onCancel={() => setDeviceTypeModalOpen(false)}
                afterClose={() => setEditingDeviceTypeItem(undefined)}
                onSuccess={refetch}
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
                    await refetch();
                    setAreaModalOpen(false);
                }}
            />
        </ProtocolConfigLayout>
    );
};

export default S7ConfigPage;
