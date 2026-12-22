import { Button } from '@heroui/react/button';
import { Download, Pencil, Trash2, Upload } from 'lucide-react';
import { type ReactNode, useMemo, useRef } from 'react';
import { PageContainer } from '@/components/page_container';
import { EmptyState, Result, Skeleton } from '@/components/ui/feedback';
import { Panel } from '@/components/ui/panel';
import { ConfirmAction, Tooltip } from '@/components/ui/popover';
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
    title: string;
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
    title,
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
            <PageContainer title={title}>
                <Result
                    status={shell.error ? 'error' : '403'}
                    title={shell.error ? '设备类型加载失败' : '无权访问'}
                    subTitle={shell.error?.message ?? '您没有权限访问此页面'}
                />
            </PageContainer>
        );
    }
    return (
        <PageContainer title={title}>
            <div className="flex h-full min-h-0 flex-col gap-3 overflow-hidden lg:flex-row lg:gap-0">
                <div className="h-48 min-h-0 shrink-0 lg:h-full lg:w-80 lg:pr-3">
                    <Panel
                        title={<span className="whitespace-nowrap">设备类型</span>}
                        className="flex h-full min-h-0 flex-col overflow-hidden"
                        styles={{
                            header: { padding: '0 12px' },
                            body: { flex: 1, minHeight: 0, overflow: 'auto', padding: 10 },
                        }}
                        extra={
                            <div className="inline-flex items-center gap-1">
                                {shell.canAdd && (
                                    <Button size="sm" onPress={onCreateType}>
                                        新增
                                    </Button>
                                )}
                                {canEdit && (
                                    <Tooltip title="编辑">
                                        <Button
                                            isIconOnly
                                            variant="outline"
                                            size="sm"
                                            aria-label="编辑"
                                            isDisabled={!activeType}
                                            onPress={() => activeType && onEditType(activeType)}
                                        >
                                            <Pencil size="1em" />
                                        </Button>
                                    </Tooltip>
                                )}
                                {shell.canDelete && (
                                    <ConfirmAction
                                        title="确认删除该设备类型？"
                                        disabled={!activeType}
                                        onConfirm={shell.deleteActiveType}
                                    >
                                        <Tooltip title="删除">
                                            <Button
                                                isIconOnly
                                                variant="danger-soft"
                                                size="sm"
                                                aria-label="删除"
                                                isDisabled={!activeType}
                                                isPending={shell.deleting}
                                            >
                                                <Trash2 size="1em" />
                                            </Button>
                                        </Tooltip>
                                    </ConfirmAction>
                                )}
                                {shell.canExport && (
                                    <Tooltip title="导出">
                                        <Button
                                            isIconOnly
                                            variant="outline"
                                            size="sm"
                                            aria-label="导出"
                                            isDisabled={shell.loading || transfer.importing}
                                            isPending={transfer.exporting}
                                            onPress={transfer.exportConfigs}
                                        >
                                            <Download size="1em" />
                                        </Button>
                                    </Tooltip>
                                )}
                                {shell.canImport && (
                                    <Tooltip title="导入">
                                        <Button
                                            isIconOnly
                                            variant="outline"
                                            size="sm"
                                            aria-label="导入"
                                            isDisabled={transfer.exporting}
                                            isPending={transfer.importing}
                                            onPress={transfer.triggerImport}
                                        >
                                            <Upload size="1em" />
                                        </Button>
                                    </Tooltip>
                                )}
                            </div>
                        }
                    >
                        <DeviceTypeTree<P>
                            items={shell.types}
                            loading={shell.loading}
                            selectedId={activeType?.id}
                            onSelect={shell.selectType}
                            summary={typeSummary}
                        />
                    </Panel>
                </div>
                <div className="min-h-0 min-w-0 flex-1">
                    <Panel
                        title={
                            <div className="flex flex-wrap items-center justify-between gap-2">
                                <div className="min-w-0 whitespace-normal">
                                    {activeType ? heading : '暂无设备类型'}
                                </div>
                                {activeType && (
                                    <div className="inline-flex flex-wrap items-center gap-2 shrink-0">
                                        {actions}
                                        {canEdit && (
                                            <Button
                                                variant="outline"
                                                onPress={() => derivedEditor.current?.create()}
                                            >
                                                新增派生值
                                            </Button>
                                        )}
                                    </div>
                                )}
                            </div>
                        }
                        className="flex h-full min-h-0 flex-col overflow-hidden"
                        styles={{
                            header: { flexShrink: 0 },
                            body: {
                                display: 'flex',
                                flexDirection: 'column',
                                flex: 1,
                                minHeight: 0,
                                overflow: 'auto',
                                padding: 16,
                            },
                        }}
                    >
                        {shell.loading ? (
                            <Skeleton paragraph={{ rows: 6 }} />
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
                            <EmptyState description="暂无设备类型，请先新增设备类型" />
                        )}
                    </Panel>
                </div>
            </div>
            {children}
        </PageContainer>
    );
}
