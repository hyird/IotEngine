import { Button } from '@heroui/react/button';
import { type ReactNode, useMemo, useState } from 'react';
import { EmptyState } from '@/components/ui/feedback';
import { Panel } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { ByteOrderOptions, numberOrDefault } from '../shared/device_type';
import { DEVICE_TYPE_BASIC_DEFAULTS } from '../shared/device_type.defaults';
import { ProtocolPointsCards } from '../shared/point_cards';
import { countPointGroups } from '../shared/point_groups';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import { normalizePacketConfig } from './device_type';
import { ModbusDeviceTypeModal } from './device_type_modal';
import type { ModbusRegister } from './modbus.types';
import { RegisterModal } from './register_modal';
import {
    DataTypeOptions,
    getRegisterTypeMeta,
    normalizeModbusRegisters,
    REGISTER_TYPE_META,
    REGISTER_TYPE_ORDER,
    RegisterTypeOptions,
} from './registers';

/**
 * Modbus 协议配置页面
 * 布局：左侧设备类型列表 + 右侧寄存器配置
 */
const ModbusConfigPage = () => {
    const shell = useProtocolConfigShell('Modbus');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, types } = shell;
    const [typeModalOpen, setTypeModalOpen] = useState(false);
    const [typeModalState, setTypeModalState] = useState<{
        mode: 'create' | 'edit';
        current?: ProtocolConfigItem<'Modbus'>;
    }>({ mode: 'create' });
    const [registerModalOpen, setRegisterModalOpen] = useState(false);
    const [registerModalState, setRegisterModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        current?: ModbusRegister;
    }>({ mode: 'create' });
    const activeConfig = activeType?.config;
    const registers = useMemo(
        () => normalizeModbusRegisters(activeConfig?.registers),
        [activeConfig]
    );
    const registerGroupCount = useMemo(() => countPointGroups(registers), [registers]);
    const writableRegisterCount = useMemo(
        () => registers.filter((register) => register.writable).length,
        [registers]
    );
    const packet = normalizePacketConfig(activeConfig?.packet);
    const handleDeleteRegister = async (registerId: string) => {
        if (!activeType || !activeConfig) return;
        await saveMutation.mutateAsync({
            id: activeType.id,
            protocol: 'Modbus',
            config: {
                ...activeConfig,
                byteOrder: activeConfig.byteOrder,
                readInterval: numberOrDefault(
                    activeConfig.readInterval,
                    DEVICE_TYPE_BASIC_DEFAULTS.readInterval
                ),
                packet: normalizePacketConfig(activeConfig.packet),
                registers: registers.filter((register) => register.id !== registerId),
            },
        });
    };
    const renderRegisterCard = (register: ModbusRegister, dragHandle: ReactNode) => {
        const meta = getRegisterTypeMeta(register.registerType);
        const typeLabel = RegisterTypeOptions.find(
            (opt) => opt.value === register.registerType
        )?.label;
        const dataTypeLabel = DataTypeOptions.find((opt) => opt.value === register.dataType)?.label;
        const byteOrderLabel = ByteOrderOptions.find(
            (opt) => opt.value === register.byteOrder
        )?.label;
        const isWritableType =
            register.registerType === 'COIL' || register.registerType === 'HOLDING_REGISTER';
        const addressLabel = `${meta.prefix}${register.address}`;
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
                            {register.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-muted">地址 {addressLabel}</div>
                    </div>
                    <div className="inline-flex items-center gap-1 shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                className="text-accent"
                                size="sm"
                                variant="ghost"
                                onPress={() => {
                                    if (!activeType) return;
                                    setRegisterModalState({
                                        mode: 'edit',
                                        typeId: activeType.id,
                                        current: register,
                                    });
                                    setRegisterModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <ConfirmAction
                                title="确认删除？"
                                onConfirm={() => handleDeleteRegister(register.id)}
                            >
                                <Button size="sm" variant="danger-soft">
                                    删除
                                </Button>
                            </ConfirmAction>
                        )}
                    </div>
                </div>

                <div className="inline-flex flex-wrap items-center gap-1.5 mb-2">
                    <StatusChip color={meta.color}>{typeLabel || meta.label}</StatusChip>
                    <StatusChip>{addressLabel}</StatusChip>
                    <StatusChip color="geekblue">{dataTypeLabel || register.dataType}</StatusChip>
                    {register.registerType === 'HOLDING_REGISTER' ||
                    register.registerType === 'INPUT_REGISTER' ? (
                        byteOrderLabel ? (
                            <StatusChip color="purple">字节序 {byteOrderLabel}</StatusChip>
                        ) : (
                            <StatusChip>字节序 继承设备</StatusChip>
                        )
                    ) : null}
                    {isWritableType && register.writable ? (
                        <StatusChip color="orange">读写</StatusChip>
                    ) : (
                        <StatusChip>只读</StatusChip>
                    )}
                    {register.unit ? <StatusChip>{register.unit}</StatusChip> : null}
                    {typeof register.decimals === 'number' ? (
                        <StatusChip>小数 {register.decimals}</StatusChip>
                    ) : null}
                </div>

                {register.remark ? (
                    <div className="text-xs leading-5 text-muted">{register.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-muted">暂无备注</div>
                )}
            </Panel>
        );
    };
    return (
        <ProtocolConfigLayout
            shell={shell}
            title="Modbus配置"
            typeSummary={(item) => `${item.config.registers?.length || 0}个寄存器`}
            onCreateType={() => {
                setTypeModalState({ mode: 'create' });
                setTypeModalOpen(true);
            }}
            onEditType={(item) => {
                setTypeModalState({ mode: 'edit', current: item });
                setTypeModalOpen(true);
            }}
            heading={
                <div className="inline-flex flex-wrap items-center gap-2">
                    <span>寄存器配置</span>
                    <StatusChip>
                        {ByteOrderOptions.find((o) => o.value === activeConfig?.byteOrder)?.label ||
                            'Big-endian'}
                    </StatusChip>
                    <StatusChip>
                        间隔 {activeConfig?.readInterval ?? DEVICE_TYPE_BASIC_DEFAULTS.readInterval}
                        s
                    </StatusChip>
                    <StatusChip>组包 gap≤{packet.mergeGap}</StatusChip>
                    <StatusChip>单包≤{packet.maxQuantity}</StatusChip>
                    <StatusChip color="blue">{registers.length} 个寄存器</StatusChip>
                    <StatusChip color="geekblue">{registerGroupCount} 个分组</StatusChip>
                    {writableRegisterCount > 0 && (
                        <StatusChip color="orange">{writableRegisterCount} 个可写</StatusChip>
                    )}
                </div>
            }
            actions={
                canAdd && (
                    <Button
                        onPress={() => {
                            if (!activeType) return;
                            setRegisterModalState({ mode: 'create', typeId: activeType.id });
                            setRegisterModalOpen(true);
                        }}
                    >
                        新增寄存器
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards
                    shell={shell}
                    nativeKey="registers"
                    nativePoints={registers}
                    renderNative={renderRegisterCard}
                    editDerived={editDerived}
                    minItemWidth={240}
                    empty={<EmptyState description="暂无寄存器，点击右上角新增寄存器" />}
                    nativeMeta={(points) =>
                        REGISTER_TYPE_ORDER.map((type) => {
                            const count = points.filter(
                                (point) => point.registerType === type
                            ).length;
                            return count > 0 ? (
                                <StatusChip key={type} color={REGISTER_TYPE_META[type].color}>
                                    {REGISTER_TYPE_META[type].short} {count}
                                </StatusChip>
                            ) : null;
                        })
                    }
                />
            )}
        >
            <ModbusDeviceTypeModal
                open={typeModalOpen}
                mode={typeModalState.mode}
                current={typeModalState.current}
                onCancel={() => setTypeModalOpen(false)}
                afterClose={() => setTypeModalState({ mode: 'create' })}
                saveMutation={saveMutation}
            />
            <RegisterModal
                open={registerModalOpen}
                mode={registerModalState.mode}
                typeId={registerModalState.typeId}
                current={registerModalState.current}
                types={types}
                onCancel={() => setRegisterModalOpen(false)}
                afterClose={() => setRegisterModalState({ mode: 'create' })}
                saveMutation={saveMutation}
            />
        </ProtocolConfigLayout>
    );
};

export default ModbusConfigPage;
