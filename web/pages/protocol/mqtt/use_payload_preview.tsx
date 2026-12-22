import { Alert, Button, Collapse, Empty, Form, Input, Table } from 'antd';
import { useCallback, useRef, useState } from 'react';
import { JsonEditor } from '@/components/json_editor';
import { createUuid } from '@/utils/uuid';
import type { MqttConfig, MqttPreviewResult } from '../protocol.types';
import { useMqttPayloadPreview } from './preview.service';

export function usePayloadPreview(compile: () => MqttConfig) {
    const payloadPreview = useMqttPayloadPreview();
    const [sampleTopic, setSampleTopic] = useState('');
    const [sampleCode, setSampleCode] = useState('');
    const [sampleTimezone, setSampleTimezone] = useState('+08:00');
    const [samplePayload, setSamplePayload] = useState(
        '{"deviceId":"D001","timestamp":1790740800123,"data":{"temperature":25.6,"humidity":60,"online":true}}'
    );
    const [preview, setPreview] = useState<{
        records: (MqttPreviewResult['records'][number] & { key: string })[];
    }>();
    const [previewError, setPreviewError] = useState('');
    const [previewBusy, setPreviewBusy] = useState(false);
    const previewSequence = useRef(0);
    const invalidatePreview = useCallback(() => {
        ++previewSequence.current;
        setPreview(undefined);
        setPreviewError('');
        setPreviewBusy(false);
    }, []);

    const parseSample = async () => {
        const sequence = ++previewSequence.current;
        setPreviewBusy(true);
        setPreview(undefined);
        setPreviewError('');
        try {
            const result = await payloadPreview.mutateAsync({
                config: compile(),
                topic: sampleTopic,
                payload: samplePayload,
                deviceCode: sampleCode,
                timezone: sampleTimezone,
            });
            if (sequence === previewSequence.current)
                setPreview({
                    records: result.records.map((record) => ({ ...record, key: createUuid() })),
                });
        } catch (error) {
            if (sequence === previewSequence.current)
                setPreviewError(error instanceof Error ? error.message : '解析失败');
        } finally {
            if (sequence === previewSequence.current) setPreviewBusy(false);
        }
    };
    return {
        invalidatePreview,
        previewPanel: (
            <Collapse
                className="mt-4"
                items={[
                    {
                        key: 'preview',
                        label: '上报解析测试',
                        children: (
                            <>
                                <Alert
                                    type="info"
                                    title="使用服务端解析器验证上报消息，不保存配置、不连接 Broker，也不下发控制消息。"
                                    className="mb-3"
                                />
                                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                                    <Form.Item label="示例 Topic">
                                        <Input
                                            aria-label="示例 Topic"
                                            value={sampleTopic}
                                            onChange={(event) => {
                                                invalidatePreview();
                                                setSampleTopic(event.target.value);
                                            }}
                                        />
                                    </Form.Item>
                                    <Form.Item
                                        label="测试设备标识符"
                                        tooltip="共享 Topic 时可留空，查看所有设备记录。"
                                    >
                                        <Input
                                            aria-label="测试设备标识符"
                                            value={sampleCode}
                                            onChange={(event) => {
                                                invalidatePreview();
                                                setSampleCode(event.target.value);
                                            }}
                                        />
                                    </Form.Item>
                                </div>
                                <Form.Item label="实际 JSON 消息">
                                    <JsonEditor
                                        label="实际 JSON 消息"
                                        value={samplePayload}
                                        onChange={(value) => {
                                            invalidatePreview();
                                            setSamplePayload(value);
                                        }}
                                    />
                                </Form.Item>
                                <Form.Item
                                    label="测试设备时区"
                                    tooltip="仅用于不含时区的 ISO 时间，格式为 ±HH:MM。"
                                >
                                    <Input
                                        value={sampleTimezone}
                                        maxLength={6}
                                        onChange={(event) => {
                                            invalidatePreview();
                                            setSampleTimezone(event.target.value);
                                        }}
                                    />
                                </Form.Item>
                                <Button onClick={parseSample} loading={previewBusy}>
                                    解析消息
                                </Button>
                                {previewError && (
                                    <Alert className="mt-3" type="error" title={previewError} />
                                )}
                                {preview?.records.map((record) => (
                                    <section key={record.key} className="mt-3">
                                        <h4>{`设备 ${record.deviceCode || '未识别'} · ${record.time}`}</h4>
                                        {record.errors.length > 0 && (
                                            <Alert
                                                type="warning"
                                                className="mb-2"
                                                title={record.errors.join('；')}
                                            />
                                        )}
                                        <Table
                                            rowKey="id"
                                            size="small"
                                            pagination={false}
                                            tableLayout="auto"
                                            scroll={{
                                                x: 'max-content',
                                            }}
                                            dataSource={record.points}
                                            columns={[
                                                {
                                                    title: '点位',
                                                    dataIndex: 'name',
                                                },
                                                {
                                                    title: '值',
                                                    dataIndex: 'value',
                                                },
                                                {
                                                    title: '单位',
                                                    dataIndex: 'unit',
                                                },
                                            ]}
                                        />
                                    </section>
                                ))}
                                {preview && preview.records.length === 0 && (
                                    <Empty description="未找到设备记录" />
                                )}
                            </>
                        ),
                    },
                ]}
            />
        ),
    };
}
