import { DeleteOutlined, DownloadOutlined, EditOutlined, UploadOutlined } from '@ant-design/icons';
import { Button, Empty, Flex, Popconfirm, Result, Skeleton, Space, Tooltip } from 'antd';
import { type ReactNode, useMemo, useRef } from 'react';
import { PageContainer } from '@/components/page_container';
import type { DerivedPoint } from '@/utils/derived_point';
import { orderPoints } from '@/utils/point_order';
import { DerivedPointsEditor, type DerivedPointsEditorHandle } from '../derived/points_editor';
import { protocolPointOptions } from '../protocol.service';
import type { ProtocolConfigItem, ProtocolType } from '../protocol.types';
import { DeviceTypeTree } from './device_type_tree';
import { protocolPointRows } from './points';
import type { ProtocolConfigShell } from './use_config_shell';

const EMPTY_DERIVED_POINTS: DerivedPoint[] = [];

const EMPTY_POINT_OPTIONS: { value: string; label: string }[] = [];

interface ProtocolConfigLayoutProps<P extends ProtocolType = ProtocolType> {
    shell: ProtocolConfigShell<P>;
    /** 设备类型列表中名称右侧的概要，如点位数量。 */
    typeSummary: (item: ProtocolConfigItem<P>) => ReactNode;
    onCreateType: () => void;
    onEditType: (item: ProtocolConfigItem<P>) => void;
    /** 选中设备类型后右侧卡片区的标题内容。 */
    heading: ReactNode;
    /** 卡片区的协议操作，排在“新增派生值”之前。 */
    actions?: ReactNode;
    /** 卡片区使用同一个派生值编辑入口，不再渲染独立列表。 */
    body: (editDerived: DerivedPointsEditorHandle['edit']) => ReactNode;
    /** 协议私有弹窗。 */
    children?: ReactNode;
}

/** 协议配置页外壳：左侧设备类型列表与操作，右侧分组配置卡片。 */
export function ProtocolConfigLayout<P extends ProtocolType = ProtocolType>({
    shell,
    typeSummary,
    onCreateType,
    onEditType,
    heading,
    actions,
    body,
    children,
}: ProtocolConfigLayoutProps<P>) {
    const { activeType, canEdit, saveMutation, transfer } = shell;
    const derivedEditor = useRef<DerivedPointsEditorHandle>(null);
    const derivedPoints = activeType?.config.derivedPoints ?? EMPTY_DERIVED_POINTS;
    const sourceOptions = useMemo(
        () => (activeType ? protocolPointOptions(activeType) : EMPTY_POINT_OPTIONS),
        [activeType]
    );
    if (!shell.canQuery || shell.error) {
        return (
            <PageContainer>
                <Result
                    status={shell.error ? 'error' : '403'}
                    title={shell.error ? '设备类型加载失败' : '无权访问'}
                    subTitle={shell.error?.message ?? '您没有权限访问此页面'}
                />
            </PageContainer>
        );
    }
    const showTree = shell.loading || !!activeType;
    return (
        <PageContainer>
            <div className={`flex min-h-0 flex-1 flex-col gap-4 ${showTree ? 'lg:flex-row' : ''}`}>
                <aside
                    className={
                        showTree
                            ? 'flex h-44 shrink-0 flex-col gap-3 border-0 border-b border-solid border-slate-200 pb-3 lg:h-auto lg:w-72 lg:border-e lg:border-b-0 lg:pe-4 lg:pb-0'
                            : 'shrink-0'
                    }
                >
                    <Flex align="center" justify="space-between" gap={8} wrap className="min-h-8">
                        <h2 className="m-0 text-sm font-semibold">设备类型</h2>
                        <Space size={4}>
                            {shell.canAdd && (
                                <Button size="small" type="primary" onClick={onCreateType}>
                                    新增
                                </Button>
                            )}
                            {canEdit && activeType && (
                                <Tooltip title="编辑">
                                    <Button
                                        size="small"
                                        aria-label="编辑"
                                        icon={<EditOutlined />}
                                        onClick={() => onEditType(activeType)}
                                    />
                                </Tooltip>
                            )}
                            {shell.canDelete && activeType && (
                                <Popconfirm
                                    title="确认删除该设备类型？"
                                    onConfirm={shell.deleteActiveType}
                                >
                                    <Tooltip title="删除">
                                        <Button
                                            size="small"
                                            danger
                                            aria-label="删除"
                                            icon={<DeleteOutlined />}
                                            loading={shell.deleting}
                                        />
                                    </Tooltip>
                                </Popconfirm>
                            )}
                            {shell.canExport && (
                                <Tooltip title="导出">
                                    <Button
                                        size="small"
                                        aria-label="导出"
                                        icon={<DownloadOutlined />}
                                        disabled={shell.loading || transfer.importing}
                                        loading={transfer.exporting}
                                        onClick={transfer.exportConfigs}
                                    />
                                </Tooltip>
                            )}
                            {shell.canImport && (
                                <Tooltip title="导入">
                                    <Button
                                        size="small"
                                        aria-label="导入"
                                        icon={<UploadOutlined />}
                                        disabled={transfer.exporting}
                                        loading={transfer.importing}
                                        onClick={transfer.triggerImport}
                                    />
                                </Tooltip>
                            )}
                        </Space>
                    </Flex>
                    {showTree && (
                        <div className="min-h-0 flex-1 overflow-auto">
                            <DeviceTypeTree<P>
                                items={shell.types}
                                loading={shell.loading}
                                selectedId={activeType?.id}
                                onSelect={shell.selectType}
                                summary={typeSummary}
                            />
                        </div>
                    )}
                </aside>
                <section className="flex min-h-0 min-w-0 flex-1 flex-col gap-3">
                    {activeType && (
                        <Flex justify="space-between" align="center" gap={8} wrap>
                            <div className="min-w-0 font-semibold wrap-anywhere">{heading}</div>
                            <Space wrap>
                                {actions}
                                {canEdit && (
                                    <Button onClick={() => derivedEditor.current?.create()}>
                                        新增派生值
                                    </Button>
                                )}
                            </Space>
                        </Flex>
                    )}
                    <div className="flex min-h-0 flex-1 flex-col overflow-auto">
                        {shell.loading ? (
                            <Skeleton active paragraph={{ rows: 6 }} />
                        ) : activeType ? (
                            <>
                                {body((point) => derivedEditor.current?.edit(point))}
                                <DerivedPointsEditor
                                    key={`derived-points:${activeType.id}`}
                                    ref={derivedEditor}
                                    points={derivedPoints}
                                    sourceOptions={sourceOptions}
                                    groups={protocolPointRows(activeType).map(
                                        (point) => point.group ?? ''
                                    )}
                                    editable={canEdit}
                                    saving={saveMutation.isPending}
                                    onSave={(points) => {
                                        const native = protocolPointRows(activeType);
                                        const config = activeType.config;
                                        return saveMutation.mutateAsync({
                                            id: activeType.id,
                                            config: {
                                                ...activeType.config,
                                                derivedPoints: points,
                                                pointOrder: orderPoints(
                                                    [...native, ...points],
                                                    config.pointOrder
                                                ).map((point) => point.id),
                                            },
                                        });
                                    }}
                                />
                            </>
                        ) : (
                            <Empty
                                className="m-auto"
                                description={
                                    shell.canAdd ? '暂无设备类型，请先新增设备类型' : '暂无设备类型'
                                }
                            />
                        )}
                    </div>
                </section>
            </div>
            {children}
        </PageContainer>
    );
}
