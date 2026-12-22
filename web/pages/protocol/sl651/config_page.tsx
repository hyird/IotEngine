import { Button, Card, Empty, Flex, Popconfirm, Space, Tag } from 'antd';
import { type ReactNode, useState } from 'react';
import { SortableGroupList } from '@/components/sortable_group_list';
import type { Protocol, SL651 } from '../protocol.types';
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

/** 带要素的功能码 */
interface FuncWithElements extends SL651.Func {
    elements: SL651.Element[];
    responseElements?: SL651.Element[];
}

const EMPTY_SL651_FUNCS: FuncWithElements[] = [];

/**
 * SL651 协议配置页面
 * 布局：左侧设备类型列表 + 右侧功能码/要素配置
 */
const SL651ConfigPage = () => {
    const shell = useProtocolConfigShell('SL651');
    const { activeType, canAdd, canEdit, canDelete, saveMutation, types, refetch } = shell;
    const activeTypeId = activeType?.id;

    const [typeModalOpen, setTypeModalOpen] = useState(false);
    const [typeModalState, setTypeModalState] = useState<{
        mode: 'create' | 'edit';
        current?: Protocol.ItemFor<'SL651'>;
    }>({ mode: 'create' });

    const [funcModalOpen, setFuncModalOpen] = useState(false);
    const [funcModalState, setFuncModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        current?: SL651.Func;
    }>({ mode: 'create' });

    const [elementModalOpen, setElementModalOpen] = useState(false);
    const [elementModalState, setElementModalState] = useState<{
        mode: 'create' | 'edit';
        typeId?: string;
        funcId?: string;
        current?: SL651.Element;
    }>({ mode: 'create' });

    const [presetModalOpen, setPresetModalOpen] = useState(false);
    const [presetModalState, setPresetModalState] = useState<{
        typeId?: string;
        funcId?: string;
        element?: SL651.Element;
    }>({});

    const [dictModalOpen, setDictModalOpen] = useState(false);
    const [dictModalState, setDictModalState] = useState<{
        typeId?: string;
        funcId?: string;
        element?: SL651.Element;
    }>({});

    const [responseModalOpen, setResponseModalOpen] = useState(false);
    const [responseModalState, setResponseModalState] = useState<{
        typeId?: string;
        func?: SL651.Func;
    }>({});

    const activeConfig = activeType?.config;
    const funcs: FuncWithElements[] = activeConfig?.funcs ?? EMPTY_SL651_FUNCS;
    const saveFuncs = async (nextFuncs: SL651.Func[]) => {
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
        nextItems: SL651.Element[],
        currentItems: SL651.Element[]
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
        await refetch();
    };
    const renderElementCard = (
        element: SL651.Element,
        record: FuncWithElements,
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
            <Card
                size="small"
                hoverable
                className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 12 } }}
            >
                <Flex justify="space-between" gap={12} align="start" className="mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-slate-800">
                            {element.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-slate-400">
                            {element.positionMode === 'OFFSET'
                                ? `正文偏移 ${element.position} 字节`
                                : `引导符 ${element.position}`}
                        </div>
                    </div>
                    <Space size={4} className="shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                size="small"
                                type="link"
                                onClick={() => {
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
                            <Popconfirm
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
                                <Button size="small" danger type="link">
                                    删除
                                </Button>
                            </Popconfirm>
                        )}
                    </Space>
                </Flex>

                <Space size={6} wrap className="mb-2">
                    <Tag color="blue">{element.encode}</Tag>
                    <Tag>{element.length} 字节</Tag>
                    {typeof element.digits === 'number' ? (
                        <Tag>小数位数 {element.digits}</Tag>
                    ) : null}
                    {element.unit ? <Tag>{element.unit}</Tag> : null}
                    {showPresetValueTag ? (
                        <Tag color="cyan">{presetValueCount} 个预设值</Tag>
                    ) : null}
                    {showDictTag ? <Tag color="purple">{dictItemCount} 个字典项</Tag> : null}
                </Space>

                {element.remark ? (
                    <div className="text-xs leading-5 text-slate-500">{element.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-slate-400">暂无备注</div>
                )}

                {(record.dir === 'DOWN' && advancedActions && canEdit) ||
                (advancedActions && element.encode === 'DICT' && canEdit) ? (
                    <Space size={4} wrap className="mt-3">
                        {record.dir === 'DOWN' && advancedActions && canEdit && (
                            <Button
                                size="small"
                                onClick={() => {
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
                                size="small"
                                onClick={() => {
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
                    </Space>
                ) : null}
            </Card>
        );
    };
    const renderGroupedElements = (
        record: FuncWithElements,
        listKind: 'elements' | 'responseElements',
        emptyDescription: string
    ) => {
        const currentItems = record[listKind] ?? [];
        return (
            <SortableGroupList
                grouped
                items={currentItems}
                minItemWidth={280}
                sectionClassName="rounded-xl border border-slate-200 bg-white p-3"
                disabled={!canEdit || saveMutation.isPending}
                empty={<Empty description={emptyDescription} />}
                onReorder={(items) => persistElements(record.id, listKind, items, currentItems)}
                renderItem={(element, dragHandle) =>
                    renderElementCard(element, record, listKind, dragHandle)
                }
            />
        );
    };
    const renderFuncCard = (record: FuncWithElements, dragHandle: ReactNode) => {
        const elementCount = record.elements?.length ?? 0;
        const responseCount = record.responseElements?.length ?? 0;
        return (
            <Card
                size="small"
                hoverable
                className="w-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
                styles={{ body: { padding: 16 } }}
            >
                <Flex justify="space-between" gap={12} align="start" className="mb-2">
                    <div className="min-w-0 flex-1">
                        <div className="truncate text-sm font-semibold text-slate-800">
                            {record.name}
                        </div>
                        <div className="mt-0.5 text-[12px] text-slate-400">
                            功能码 {record.funcCode}
                        </div>
                    </div>
                    <Space size={4} className="shrink-0">
                        {dragHandle}
                        {canEdit && (
                            <Button
                                size="small"
                                type="link"
                                onClick={() => {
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
                            <Popconfirm
                                title="确认删除？"
                                onConfirm={() => handleDeleteFunc(record.id)}
                            >
                                <Button size="small" danger type="link">
                                    删除
                                </Button>
                            </Popconfirm>
                        )}
                    </Space>
                </Flex>

                <Space size={6} wrap className="mb-2">
                    <Tag color={record.dir === 'UP' ? 'green' : 'orange'}>
                        {record.dir === 'UP' ? '上行' : '下行'}
                    </Tag>
                    <Tag color="blue">{elementCount} 个要素</Tag>
                    {record.dir === 'DOWN' ? (
                        <Tag color="cyan">{responseCount} 个应答要素</Tag>
                    ) : null}
                </Space>

                {record.remark ? (
                    <div className="text-xs leading-5 text-slate-500">{record.remark}</div>
                ) : (
                    <div className="text-xs leading-5 text-slate-400">暂无备注</div>
                )}

                <Space size={4} wrap className="mt-3">
                    {record.dir === 'DOWN' && canEdit && (
                        <Button
                            size="small"
                            onClick={() => {
                                if (!activeTypeId) return;
                                setResponseModalState({ typeId: activeTypeId, func: record });
                                setResponseModalOpen(true);
                            }}
                        >
                            应答要素
                        </Button>
                    )}
                </Space>

                <div className="mt-4 space-y-4">
                    <div>
                        <Flex justify="space-between" align="center" gap={12} className="mb-2">
                            <div className="text-sm font-semibold text-slate-700">要素配置</div>
                            {canAdd && (
                                <Button
                                    size="small"
                                    type="primary"
                                    onClick={() => {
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
                        </Flex>
                        {renderGroupedElements(record, 'elements', '暂无要素')}
                    </div>
                    {record.dir === 'DOWN' && (
                        <div>
                            <div className="mb-2 text-sm font-semibold text-slate-700">
                                应答要素
                            </div>
                            {renderGroupedElements(record, 'responseElements', '暂无应答要素')}
                        </div>
                    )}
                </div>
            </Card>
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
                        type="primary"
                        onClick={() => {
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
                    empty={<Empty description="暂无功能码，点击右上角新增功能码" />}
                />
            )}
        >
            <Sl651DeviceTypeModal
                open={typeModalOpen}
                mode={typeModalState.mode}
                current={typeModalState.current}
                onCancel={() => setTypeModalOpen(false)}
                afterClose={() => setTypeModalState({ mode: 'create' })}
                onSuccess={refetch}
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
                onSuccess={refetch}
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
                onSuccess={refetch}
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
                onSuccess={refetch}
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
                onSuccess={refetch}
                saveMutation={saveMutation}
            />
            <ResponseElementsModal
                open={responseModalOpen}
                typeId={responseModalState.typeId}
                func={responseModalState.func}
                types={types}
                onCancel={() => setResponseModalOpen(false)}
                afterClose={() => setResponseModalState({})}
                onSuccess={refetch}
                saveMutation={saveMutation}
            />
        </ProtocolConfigLayout>
    );
};

export default SL651ConfigPage;
