import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { useState } from 'react';
import { EmptyState } from '@/components/ui/feedback';
import { StatusChip } from '@/components/ui/status';
import { useProtocolConfigIdByName } from '../protocol.service';
import type { ProtocolConfigItem } from '../protocol.types';
import { ProtocolConfigLayout } from '../shared/config_layout';
import { PointCard, ProtocolPointsCards } from '../shared/point_cards';
import { useProtocolConfigShell } from '../shared/use_config_shell';
import type { MqttEditorSeed } from './editor.types';
import { MqttEditorModal } from './editor_modal';
import { buildMqttEditorSeed } from './editor_seed';
import type { MqttPoint } from './mqtt.types';
import { EMPTY_MQTT_POINTS, MQTT_POINT_TYPES } from './point';
import { formatMqttFieldPath } from './template.schema';

export default function MqttConfigPage() {
    const shell = useProtocolConfigShell('MQTT');
    const { activeType: active, canEdit, saveMutation: save, selectType } = shell;
    const idByName = useProtocolConfigIdByName('MQTT');

    const [open, setOpen] = useState(false);
    const [seed, setSeed] = useState<MqttEditorSeed>();
    const config = active?.config;

    const edit = (item?: ProtocolConfigItem<'MQTT'>, initialTab = 'points', pointId?: string) => {
        try {
            const nextSeed = buildMqttEditorSeed(item, initialTab, pointId);
            setSeed(nextSeed);
            setOpen(true);
        } catch (error) {
            toast.danger(error instanceof Error ? error.message : '无法读取消息模板');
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
                <div className="inline-flex flex-wrap items-center gap-1">
                    <span>属性配置</span>
                    <StatusChip>MQTT 3.1.1</StatusChip>
                    <StatusChip color="blue">{config?.points.length ?? 0} 个点位</StatusChip>
                    <StatusChip color="orange">
                        {config?.points.filter((point) => point.writable).length ?? 0} 个可写
                    </StatusChip>
                </div>
            }
            actions={canEdit && <Button onPress={() => edit(active)}>编辑属性与消息</Button>}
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
                        empty={<EmptyState description="暂无属性，点击右上角编辑属性与消息" />}
                        renderNative={(point, dragHandle) => (
                            <PointCard
                                name={point.name}
                                subtitle={`消息路径 ${mqttPointPath(point)}`}
                                dragHandle={dragHandle}
                                tags={
                                    <>
                                        <StatusChip color="geekblue">
                                            {MQTT_POINT_TYPES.find(
                                                (item) => item.value === point.dataType
                                            )?.label ?? point.dataType}
                                        </StatusChip>
                                        {point.writable ? (
                                            <StatusChip color="orange">读写</StatusChip>
                                        ) : (
                                            <StatusChip>只读</StatusChip>
                                        )}
                                        {point.unit ? <StatusChip>{point.unit}</StatusChip> : null}
                                        {point.enumValues?.length ? (
                                            <StatusChip color="cyan">
                                                {point.enumValues.length} 个枚举
                                            </StatusChip>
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
                onSave={async (payload) => {
                    await save.mutateAsync({
                        protocol: 'MQTT',
                        ...payload,
                    });
                    setOpen(false);
                    selectType(payload.id ?? idByName(payload.name));
                }}
            />
        </ProtocolConfigLayout>
    );
}
