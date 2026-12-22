import { Button } from '@heroui/react/button';
import { type ReactNode, useState } from 'react';
import { SortableGroupList } from '@/components/sortable_group_list';
import { EmptyState } from '@/components/ui/feedback';
import { Panel } from '@/components/ui/panel';
import { ConfirmAction } from '@/components/ui/popover';
import { StatusChip } from '@/components/ui/status';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { ProtocolPointsCards } from '../shared/point_cards';
import { hasSameGroupedOrder } from '../shared/point_groups';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import { Sl651DeviceTypeModal } from './device_type_modal';
import { DictConfigModal } from './dictionary_modal';
import { ElementModal } from './element_modal';
import { FuncModal } from './function_modal';
import { PresetValueModal } from './preset_value_modal';
import { ResponseElementsModal } from './response_elements_modal';
import type { SL651Element, SL651Func } from './sl651.types';

const EMPTY_SL651_FUNCS: SL651Func[] = [];

/**
 * SL651 协议配置页面
 * 布局：左侧设备类型列表 + 右侧功能码/要素配置
 */
const SL651ConfigPage = () => {
    const shell = useProtocolConfigShell('SL651');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, types } = shell;
    const activeTypeId = activeType?.id;

    const [typeModalOpen, setTypeModalOpen] = useState(false);
    const [typeModalState, setTypeModalState] = useState<{
        mode: 'create' | 'edit';
        current?: ProtocolConfigItem<'SL651'>;
    }>({ mode: 'create' });

    const [funcModalOpen, setFuncModalOpen] = useState(false);
    const [funcModalState, setFuncModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        current?: SL651Func;
    }>({ mode: 'create' });

    const [elementModalOpen, setElementModalOpen] = useState(false);
    const [elementModalState, setElementModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        funcId?: string;
        current?: SL651Element;
    }>({ mode: 'create' });

    const [presetModalOpen, setPresetModalOpen] = useState(false);
    const [presetModalState, setPresetModalState] = useState<{
        typeId?: string;
        funcId?: string;
        element?: SL651Element;
    }>({});

    const [dictModalOpen, setDictModalOpen] = useState(false);
    const [dictModalState, setDictModalState] = useState<{
        typeId?: string;
        funcId?: string;
        element?: SL651Element;
    }>({});

    const [responseModalOpen, setResponseModalOpen] = useState(false);
    const [responseModalState, setResponseModalState] = useState<{
        typeId?: string;
        func?: SL651Func;
    }>({});

    const activeConfig = activeType?.config;
    const funcs: SL651Func[] = activeConfig?.funcs ?? EMPTY_SL651_FUNCS;
    const saveFuncs = async (nextFuncs: SL651Func[]) => {
        if (!activeTypeId) return;
        await saveMutation.mutateAsync({
            id: activeTypeId,
            protocol: 'SL651',
            config: { ...activeConfig, funcs: nextFuncs },
        });
    };
    const handleDeleteFunc = (funcId: string) =>
        saveFuncs(funcs.filter((func) => func.id !== funcId));
    const persistElements = async (
        funcId: string,
        listKind: 'elements' | 'responseElements',
        nextItems: SL651Element[],
        currentItems: SL651Element[]
    ) => {
        if (hasSameGroupedOrder(nextItems, currentItems)) return;
        await saveFuncs(
            funcs.map((func) => {
                if (func.id !== funcId) return func;
                return listKind === 'responseElements'
                    ? { ...func, responseElements: nextItems.length > 0 ? nextItems : undefined }
                    : { ...func, elements: nextItems };
            })
        );
    };
    const renderElementCard = (
        element: SL651Element,
        record: SL651Func,
        listKind: 'elements' | 'responseElements',
        dragHandle: ReactNode
    ) => {
        const advancedActions = listKind === 'elements';
        const currentItems = record[listKind] ?? [];
        const presetValueCount = element.options?.length ?? 0;
        const dictItemCount = element.dictConfig?.items?.length ?? 0;
        const showPresetValueTag = record.dir === 'DOWN' && advancedActions && presetValueCount > 0;
        const showDictTag = advancedActions && element.encode === 'DICT' && dictItemCount > 0;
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
                            {element.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-muted">
                            {element.positionMode === 'OFFSET'
                                ? `正文偏移 ${element.position} 字节`
                                : `引导符 ${element.position}`}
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
                                    if (!activeTypeId) return;
                                    if (advancedActions) {
                                        setElementModalState({
                                            mode: 'edit',
                                            typeId: activeTypeId,
                                            funcId: record.id,
                                            current: element,
                                        });
                                        setElementModalOpen(true);
                                    } else {
                                        setResponseModalState({
                                            typeId: activeTypeId,
                                            func: record,
                                        });
                                        setResponseModalOpen(true);
                                    }
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <ConfirmAction
                                title="确认删除？"
                                onConfirm={() =>
                                    persistElements(
                                        record.id,
                                        listKind,
                                        currentItems.filter((item) => item.id !== element.id),
                                        currentItems
                                    )
                                }
                            >
                                <Button size="sm" variant="danger-soft">
                                    删除
                                </Button>
                            </ConfirmAction>
                        )}
                    </div>
                </div>

                <div className="inline-flex flex-wrap items-center gap-1.5 mb-2">
                    <StatusChip color="blue">{element.encode}</StatusChip>
                    <StatusChip>{element.length} 字节</StatusChip>
                    {typeof element.digits === 'number' ? (
                        <StatusChip>小数位数 {element.digits}</StatusChip>
                    ) : null}
                    {element.unit ? <StatusChip>{element.unit}</StatusChip> : null}
                    {showPresetValueTag ? (
                        <StatusChip color="cyan">{presetValueCount} 个预设值</StatusChip>
                    ) : null}
                    {showDictTag ? (
                        <StatusChip color="purple">{dictItemCount} 个字典项</StatusChip>
                    ) : null}
                </div>

                {element.remark ? (
                    <div className="text-xs leading-5 text-muted">{element.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-muted">暂无备注</div>
                )}

                {(record.dir === 'DOWN' && advancedActions && canEdit) ||
                (advancedActions && element.encode === 'DICT' && canEdit) ? (
                    <div className="inline-flex flex-wrap items-center gap-1 mt-3">
                        {record.dir === 'DOWN' && advancedActions && canEdit && (
                            <Button
                                variant="outline"
                                size="sm"
                                onPress={() => {
                                    if (!activeTypeId) return;
                                    setPresetModalState({
                                        typeId: activeTypeId,
                                        funcId: record.id,
                                        element,
                                    });
                                    setPresetModalOpen(true);
                                }}
                            >
                                预设值
                            </Button>
                        )}
                        {advancedActions && element.encode === 'DICT' && canEdit && (
                            <Button
                                variant="outline"
                                size="sm"
                                onPress={() => {
                                    if (!activeTypeId) return;
                                    setDictModalState({
                                        typeId: activeTypeId,
                                        funcId: record.id,
                                        element,
                                    });
                                    setDictModalOpen(true);
                                }}
                            >
                                字典
                            </Button>
                        )}
                    </div>
                ) : null}
            </Panel>
        );
    };
    const renderGroupedElements = (
        record: SL651Func,
        listKind: 'elements' | 'responseElements',
        emptyDescription: string
    ) => {
        const currentItems = record[listKind] ?? [];
        return (
            <SortableGroupList
                grouped
                items={currentItems}
                minItemWidth={280}
                sectionClassName="rounded-xl border border-separator bg-surface p-3"
                disabled={!canEdit || saveMutation.isPending}
                empty={<EmptyState description={emptyDescription} />}
                onReorder={(items) => persistElements(record.id, listKind, items, currentItems)}
                renderItem={(element, dragHandle) =>
                    renderElementCard(element, record, listKind, dragHandle)
                }
            />
        );
    };
    const renderFuncCard = (record: SL651Func, dragHandle: ReactNode) => {
        const elementCount = record.elements?.length ?? 0;
        const responseCount = record.responseElements?.length ?? 0;
        return (
            <Panel
                size="small"
                hoverable
                className="w-full border-separator shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 16 } }}
            >
                <div className="flex items-start justify-between gap-3 mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-foreground">
                            {record.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-muted">
                            功能码 {record.funcCode}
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
                                    if (!activeTypeId) return;
                                    setFuncModalState({
                                        mode: 'edit',
                                        typeId: activeTypeId,
                                        current: record,
                                    });
                                    setFuncModalOpen(true);
                                }}
                            >
                                编辑
                            </Button>
                        )}
                        {canDelete && (
                            <ConfirmAction
                                title="确认删除？"
                                onConfirm={() => handleDeleteFunc(record.id)}
                            >
                                <Button size="sm" variant="danger-soft">
                                    删除
                                </Button>
                            </ConfirmAction>
                        )}
                    </div>
                </div>

                <div className="inline-flex flex-wrap items-center gap-1.5 mb-2">
                    <StatusChip color={record.dir === 'UP' ? 'green' : 'orange'}>
                        {record.dir === 'UP' ? '上行' : '下行'}
                    </StatusChip>
                    <StatusChip color="blue">{elementCount} 个要素</StatusChip>
                    {record.dir === 'DOWN' ? (
                        <StatusChip color="cyan">{responseCount} 个应答要素</StatusChip>
                    ) : null}
                </div>

                {record.remark ? (
                    <div className="text-xs leading-5 text-muted">{record.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-muted">暂无备注</div>
                )}

                <div className="inline-flex flex-wrap items-center gap-1 mt-3">
                    {record.dir === 'DOWN' && canEdit && (
                        <Button
                            variant="outline"
                            size="sm"
                            onPress={() => {
                                if (!activeTypeId) return;
                                setResponseModalState({ typeId: activeTypeId, func: record });
                                setResponseModalOpen(true);
                            }}
                        >
                            应答要素
                        </Button>
                    )}
                </div>

                <div className="mt-4 space-y-4">
                    <div>
                        <div className="flex items-center justify-between gap-3 mb-2">
                            <div className="text-sm font-semibold text-secondary">要素配置</div>
                            {canAdd && (
                                <Button
                                    size="sm"
                                    onPress={() => {
                                        if (!activeTypeId) return;
                                        setElementModalState({
                                            mode: 'create',
                                            typeId: activeTypeId,
                                            funcId: record.id,
                                        });
                                        setElementModalOpen(true);
                                    }}
                                >
                                    新增要素
                                </Button>
                            )}
                        </div>
                        {renderGroupedElements(record, 'elements', '暂无要素')}
                    </div>
                    {record.dir === 'DOWN' && (
                        <div>
                            <div className="mb-2 text-sm font-semibold text-secondary">
                                应答要素
                            </div>
                            {renderGroupedElements(record, 'responseElements', '暂无应答要素')}
                        </div>
                    )}
                </div>
            </Panel>
        );
    };
    return (
        <ProtocolConfigLayout
            shell={shell}
            title="SL651配置"
            typeSummary={(item) => item.config.responseMode || 'M1'}
            onCreateType={() => {
                setTypeModalState({ mode: 'create' });
                setTypeModalOpen(true);
            }}
            onEditType={(item) => {
                setTypeModalState({ mode: 'edit', current: item });
                setTypeModalOpen(true);
            }}
            heading="功能码配置"
            actions={
                canAdd && (
                    <Button
                        onPress={() => {
                            if (!activeTypeId) return;
                            setFuncModalState({ mode: 'create', typeId: activeTypeId });
                            setFuncModalOpen(true);
                        }}
                    >
                        新增功能码
                    </Button>
                )
            }
            body={(editDerived) => (
                <ProtocolPointsCards
                    shell={shell}
                    nativeKey="funcs"
                    nativePoints={funcs}
                    renderNative={renderFuncCard}
                    editDerived={editDerived}
                    minItemWidth={10000}
                    empty={<EmptyState description="暂无功能码，点击右上角新增功能码" />}
                />
            )}
        >
            <Sl651DeviceTypeModal
                open={typeModalOpen}
                mode={typeModalState.mode}
                current={typeModalState.current}
                onCancel={() => setTypeModalOpen(false)}
                afterClose={() => setTypeModalState({ mode: 'create' })}
                saveMutation={saveMutation}
            />
            <FuncModal
                open={funcModalOpen}
                mode={funcModalState.mode}
                typeId={funcModalState.typeId}
                current={funcModalState.current}
                types={types}
                onCancel={() => setFuncModalOpen(false)}
                afterClose={() => setFuncModalState({ mode: 'create' })}
                saveMutation={saveMutation}
            />
            <ElementModal
                open={elementModalOpen}
                mode={elementModalState.mode}
                typeId={elementModalState.typeId}
                funcId={elementModalState.funcId}
                current={elementModalState.current}
                types={types}
                onCancel={() => setElementModalOpen(false)}
                afterClose={() => setElementModalState({ mode: 'create' })}
                saveMutation={saveMutation}
            />
            <PresetValueModal
                open={presetModalOpen}
                typeId={presetModalState.typeId}
                funcId={presetModalState.funcId}
                element={presetModalState.element}
                types={types}
                onCancel={() => setPresetModalOpen(false)}
                afterClose={() => setPresetModalState({})}
                saveMutation={saveMutation}
            />
            <DictConfigModal
                open={dictModalOpen}
                typeId={dictModalState.typeId}
                funcId={dictModalState.funcId}
                element={dictModalState.element}
                types={types}
                onCancel={() => setDictModalOpen(false)}
                afterClose={() => setDictModalState({})}
                saveMutation={saveMutation}
            />
            <ResponseElementsModal
                open={responseModalOpen}
                typeId={responseModalState.typeId}
                func={responseModalState.func}
                types={types}
                onCancel={() => setResponseModalOpen(false)}
                afterClose={() => setResponseModalState({})}
                saveMutation={saveMutation}
            />
        </ProtocolConfigLayout>
    );
};

export default SL651ConfigPage;
