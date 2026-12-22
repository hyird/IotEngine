import { DeleteOutlined, DownloadOutlined, EditOutlined, UploadOutlined } from '@ant-design/icons';
import { Button, Card, Empty, Flex, Popconfirm, Result, Skeleton, Space, Tooltip } from 'antd';
import { type ReactNode, useMemo, useRef } from 'react';
import { PageContainer } from '@/components/page_container';
import type { DerivedPoint } from '@/utils/derived_point';
import { orderPoints } from '@/utils/point_order';
import { DerivedPointsEditor, type DerivedPointsEditorHandle } from '../derived/points_editor';
import { protocolPointOptions } from '../protocol.service';
import type { DeviceTypeCommonConfig, Protocol } from '../protocol.types';
import { DeviceTypeTree } from './device_type_tree';
import { protocolDerivedPoints, protocolPointRows } from './points';
import type { ProtocolConfigShell } from './use_config_shell';

const EMPTY_DERIVED_POINTS: DerivedPoint[] = [];

const EMPTY_POINT_OPTIONS: { value: string; label: string }[] = [];

interface ProtocolConfigLayoutProps<P extends Protocol.Type = Protocol.Type> {
    shell: ProtocolConfigShell<P>;
    title: string;
    /** 设备类型列表中名称右侧的概要，如点位数量。 */
    typeSummary: (item: Protocol.ItemFor<P>) => ReactNode;
    onCreateType: () => void;
    onEditType: (item: Protocol.ItemFor<P>) => void;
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
export function ProtocolConfigLayout<P extends Protocol.Type = Protocol.Type>({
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
    const derivedPoints = useMemo(
        () => (activeType ? protocolDerivedPoints(activeType) : EMPTY_DERIVED_POINTS),
        [activeType]
    );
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
                <div className="h-48 min-h-0 shrink-0 lg:h-full lg:w-[272px] lg:pr-3">
                    <Card
                        title={<span className="whitespace-nowrap">设备类型</span>}
                        className="flex h-full min-h-0 flex-col overflow-hidden"
                        styles={{
                            header: { padding: '0 12px' },
                            body: { flex: 1, minHeight: 0, overflow: 'auto', padding: 10 },
                        }}
                        extra={
                            <Space size={4}>
                                {shell.canAdd && (
                                    <Button size="small" type="primary" onClick={onCreateType}>
                                        新增
                                    </Button>
                                )}
                                {canEdit && (
                                    <Tooltip title="编辑">
                                        <Button
                                            size="small"
                                            aria-label="编辑"
                                            icon={<EditOutlined />}
                                            disabled={!activeType}
                                            onClick={() => activeType && onEditType(activeType)}
                                        />
                                    </Tooltip>
                                )}
                                {shell.canDelete && (
                                    <Popconfirm
                                        title="确认删除该设备类型？"
                                        disabled={!activeType}
                                        onConfirm={shell.deleteActiveType}
                                    >
                                        <Tooltip title="删除">
                                            <Button
                                                size="small"
                                                danger
                                                aria-label="删除"
                                                icon={<DeleteOutlined />}
                                                disabled={!activeType}
                                                loading={shell.deleteMutation.isPending}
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
                        }
                    >
                        <DeviceTypeTree
                            items={shell.types}
                            loading={shell.loading}
                            selectedId={activeType?.id}
                            onSelect={shell.selectType}
                            summary={typeSummary}
                        />
                    </Card>
                </div>
                <div className="min-h-0 min-w-0 flex-1">
                    <Card
                        title={
                            <Flex justify="space-between" align="center" gap={8} wrap>
                                <div className="min-w-0 whitespace-normal">
                                    {activeType ? heading : '暂无设备类型'}
                                </div>
                                {activeType && (
                                    <Space wrap className="shrink-0">
                                        {actions}
                                        {canEdit && (
                                            <Button onClick={() => derivedEditor.current?.create()}>
                                                新增派生值
                                            </Button>
                                        )}
                                    </Space>
                                )}
                            </Flex>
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
                                        const config = activeType.config as DeviceTypeCommonConfig;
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
                            <Empty description="暂无设备类型，请先新增设备类型" />
                        )}
                    </Card>
                </div>
            </div>
            {children}
        </PageContainer>
    );
}
