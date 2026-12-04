import { App, Button, Empty, Space, Tag } from 'antd';
import { useState } from 'react';
import { formatMqttFieldPath } from '../protocol.schema';
import type { MqttConfig, MqttPoint, Protocol } from '../protocol.types';
import {
    buildMqttEditorSeed,
    MQTT_POINT_TYPES,
    MqttEditorModal,
    type MqttEditorSeed,
} from './mqtt_editor_modal';
import {
    PointCard,
    ProtocolConfigLayout,
    ProtocolPointsCards,
    useProtocolConfigShell,
} from './protocol_config_layout';

const EMPTY_MQTT_POINTS: MqttPoint[] = [];

export function MqttConfigPage() {
    const shell = useProtocolConfigShell('MQTT');
    const { activeType: active, canEdit, saveMutation: save, refetch, selectType } = shell;
    const { message } = App.useApp();
    const [open, setOpen] = useState(false);
    const [seed, setSeed] = useState<MqttEditorSeed>();
    const config = active?.config;

    const edit = (item?: Protocol.ItemFor<'MQTT'>, initialTab = 'points', pointId?: string) => {
        try {
            const nextSeed = buildMqttEditorSeed(item, initialTab, pointId);
            setSeed(nextSeed);
            setOpen(true);
        } catch (error) {
            message.error(error instanceof Error ? error.message : '无法读取消息模板');
        }
    };

    const mqttPointPath = (point: MqttPoint) =>
        config?.reports
            ? config.reports
                  .flatMap((report) =>
                      report.pointFields
                          .filter((field) => field.pointId === point.id)
                          .map((field) => `${report.name}：${formatMqttFieldPath(field.field)}`)
                  )
                  .join('；') || '—'
            : formatMqttFieldPath(point.field) || '—';

    return (
        <ProtocolConfigLayout
            shell={shell}
            title="MQTT 配置"
            typeSummary={(item) => `${item.config.points?.length ?? 0} 个点位`}
            onCreateType={() => edit()}
            onEditType={(item) => edit(item)}
            heading={
                <Space size={4} wrap>
                    <span>属性配置</span>
                    <Tag>MQTT 3.1.1</Tag>
                    <Tag color="blue">{config?.points.length ?? 0} 个点位</Tag>
                    <Tag color="orange">
                        {config?.points.filter((point) => point.writable).length ?? 0} 个可写
                    </Tag>
                </Space>
            }
            actions={
                canEdit && (
                    <Button type="primary" onClick={() => edit(active)}>
                        编辑属性与消息
                    </Button>
                )
            }
            body={(editDerived) => (
                <>
                    <div className="mb-3 shrink-0 space-y-1 break-all text-sm">
                        {config?.reports ? (
                            config.reports.map((report) => (
                                <div key={report.id}>
                                    {report.name}：{report.topic}
                                </div>
                            ))
                        ) : (
                            <div>上报 Topic：{config?.topic}</div>
                        )}
                        {config?.commandTopic && <div>控制 Topic：{config.commandTopic}</div>}
                        {config?.commands?.map((command) => (
                            <div key={command.id}>
                                {command.name}：{command.topic}
                            </div>
                        ))}
                    </div>
                    <ProtocolPointsCards
                        shell={shell}
                        nativeKey="points"
                        editDerived={editDerived}
                        nativePoints={config?.points ?? EMPTY_MQTT_POINTS}
                        minItemWidth={240}
                        empty={<Empty description="暂无属性，点击右上角编辑属性与消息" />}
                        renderNative={(point, dragHandle) => (
                            <PointCard
                                name={point.name}
                                subtitle={`消息路径 ${mqttPointPath(point)}`}
                                dragHandle={dragHandle}
                                tags={
                                    <>
                                        <Tag color="geekblue">
                                            {MQTT_POINT_TYPES.find(
                                                (item) => item.value === point.dataType
                                            )?.label ?? point.dataType}
                                        </Tag>
                                        {point.writable ? (
                                            <Tag color="orange">读写</Tag>
                                        ) : (
                                            <Tag>只读</Tag>
                                        )}
                                        {point.unit ? <Tag>{point.unit}</Tag> : null}
                                        {point.enumValues?.length ? (
                                            <Tag color="cyan">{point.enumValues.length} 个枚举</Tag>
                                        ) : null}
                                    </>
                                }
                            />
                        )}
                    />
                </>
            )}
        >
            <MqttEditorModal
                open={open}
                seed={seed}
                canEdit={canEdit}
                saving={save.isPending}
                onCancel={() => setOpen(false)}
                afterClose={() => setSeed(undefined)}
                onSave={async (payload: {
                    id?: string;
                    name: string;
                    enabled: boolean;
                    remark?: string;
                    config: MqttConfig;
                }) => {
                    await save.mutateAsync({
                        protocol: 'MQTT',
                        ...payload,
                    });
                    setOpen(false);
                    const refreshed = await refetch();
                    selectType(
                        payload.id ?? refreshed.data?.find((item) => item.name === payload.name)?.id
                    );
                }}
            />
        </ProtocolConfigLayout>
    );
}

export default MqttConfigPage;
