import type { FormInstance } from 'antd';
import { Form, Select, Tag } from 'antd';
import { FormulaEditor } from '@/components/formula_editor';
import { useDeviceOptions } from '@/pages/device/device.service';
import { useProtocolExpressionTest } from '@/pages/protocol/protocol.service';
import { SYNC_FORMULA_VARIABLES } from '../sync.schema';
import type { Sync } from '../sync.types';
import { useSyncPoints, validateSyncFormula } from './editor.service';

/** 点位列表中缺少已保存点位时（点位被删除或不再可写）仍显示其名称，避免只剩 ID。 */
function toPointOptions(points: Sync.Point[], saved?: { id: string; name: string }) {
    const options: { value: string; label: string; point?: Sync.Point }[] = points.map((point) => ({
        value: point.id,
        label: point.name,
        point,
    }));
    if (saved && !points.some((point) => point.id === saved.id))
        options.unshift({ value: saved.id, label: saved.name });
    return options;
}
function renderPointOption(option: { label?: unknown; data: { point?: Sync.Point } }) {
    const point = option.data.point;
    return (
        <div className="flex items-center justify-between gap-2">
            <span className="truncate">{String(option.label ?? '')}</span>
            {point && (
                <span className="flex shrink-0 items-center gap-1 text-xs text-slate-500">
                    {point.data_type}
                    {point.unit ? ` · ${point.unit}` : ''}
                    {point.kind === 'derived' && <Tag className="m-0">派生</Tag>}
                </span>
            )}
        </div>
    );
}

export function PointFields({
    form,
    open,
    editing,
}: {
    form: FormInstance<Partial<Sync.RuleDto>>;
    open: boolean;
    editing: Sync.RuleItem | null;
}) {
    const sourceDeviceId = Form.useWatch('source_device_id', form);
    const targetDeviceId = Form.useWatch('target_device_id', form);
    const sourcePointId = Form.useWatch('source_point_id', form);
    const targetPointId = Form.useWatch('target_point_id', form);
    const expressionTest = useProtocolExpressionTest();
    const { data: devices = [], isLoading: devicesLoading } = useDeviceOptions({ enabled: open });
    const { data: sourcePoints = [], isFetching: sourcePointsLoading } = useSyncPoints(
        sourceDeviceId,
        { enabled: open }
    );
    const { data: targetPoints = [], isFetching: targetPointsLoading } = useSyncPoints(
        targetDeviceId,
        { enabled: open }
    );
    const sourceDeviceOptions = devices.map((device) => ({
        value: device.id,
        label: device.name,
    }));
    const targetDeviceOptions = devices.map((device) => ({
        value: device.id,
        label: device.name,
        disabled: device.can_command === false,
    }));
    const savedSource =
        editing && editing.source_device_id === sourceDeviceId
            ? { id: editing.source_point_id, name: editing.source_point_name }
            : undefined;
    const savedTarget =
        editing && editing.target_device_id === targetDeviceId
            ? { id: editing.target_point_id, name: editing.target_point_name }
            : undefined;
    const sourcePointOptions = toPointOptions(sourcePoints, savedSource);
    const targetPointOptions = toPointOptions(
        targetPoints.filter((point) => point.kind === 'native' && point.writable),
        savedTarget
    );

    const sourcePoint = sourcePoints.find((point) => point.id === sourcePointId);
    const targetPoint = targetPoints.find((point) => point.id === targetPointId);
    const formulaVariables = SYNC_FORMULA_VARIABLES.map((name) => ({
        name,
        description: sourcePoint
            ? `源点位：${sourcePoint.name} · ${sourcePoint.data_type}${sourcePoint.unit ? ` · ${sourcePoint.unit}` : ''}`
            : '源点位当前值',
    }));
    const testFormula = async (formula: string, inputs: { alias: string; value: number }[]) => {
        const result = await expressionTest.mutateAsync({
            expression: formula,
            inputs,
            unit: '',
            unitRules: [],
        });
        // 结果按目标点位写入，单位即目标点位单位（不含上下限截断与类型转换）。
        return { value: String(result.value), unit: targetPoint?.unit ?? '' };
    };
    return (
        <>
            <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                <Form.Item label="源设备" name="source_device_id" required>
                    <Select
                        showSearch
                        optionFilterProp="label"
                        options={sourceDeviceOptions}
                        loading={devicesLoading}
                        placeholder="选择源设备"
                    />
                </Form.Item>
                <Form.Item label="源点位" name="source_point_id" required>
                    <Select
                        showSearch
                        optionFilterProp="label"
                        options={sourcePointOptions}
                        optionRender={renderPointOption}
                        loading={sourcePointsLoading}
                        disabled={!sourceDeviceId}
                        placeholder={sourceDeviceId ? '选择源点位' : '请先选择源设备'}
                    />
                </Form.Item>
                <Form.Item label="目标设备" name="target_device_id" required>
                    <Select
                        showSearch
                        optionFilterProp="label"
                        options={targetDeviceOptions}
                        loading={devicesLoading}
                        placeholder="选择目标设备"
                    />
                </Form.Item>
                <Form.Item
                    label="目标点位"
                    name="target_point_id"
                    required
                    tooltip="仅列出可写的原生点位"
                >
                    <Select
                        showSearch
                        optionFilterProp="label"
                        options={targetPointOptions}
                        optionRender={renderPointOption}
                        loading={targetPointsLoading}
                        disabled={!targetDeviceId}
                        placeholder={targetDeviceId ? '选择目标点位' : '请先选择目标设备'}
                    />
                </Form.Item>
            </div>
            <Form.Item
                label="公式"
                name="expression"
                rules={[
                    {
                        validator: async (_, value?: string) => {
                            if (value?.trim()) await validateSyncFormula(value.trim());
                        },
                    },
                ]}
                validateTrigger="onBlur"
            >
                <FormulaEditor
                    label="公式"
                    variables={formulaVariables}
                    placeholder="x"
                    validate={validateSyncFormula}
                    test={testFormula}
                />
            </Form.Item>
        </>
    );
}
