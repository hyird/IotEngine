import { Button } from '@heroui/react/button';
import { toast } from '@heroui/react/toast';
import { type Ref, useImperativeHandle, useMemo, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { FormulaEditor } from '@/components/formula_editor';
import { HelpTip } from '@/components/help_tip';
import { SortableGroupList } from '@/components/sortable_group_list';
import { RadioGroup } from '@/components/ui/choice';
import { Notice } from '@/components/ui/feedback';
import { Field, FieldList, Form, useForm, useWatch } from '@/components/ui/form';
import { Input, NumberInput } from '@/components/ui/input';
import { Panel, SectionDivider } from '@/components/ui/panel';
import { AutoComplete, Select } from '@/components/ui/select';
import {
    DERIVED_DATA_TYPES,
    type DerivedPoint,
    derivedDataType,
    derivedPointSchema,
    isDerivedInteger,
} from '@/utils/derived_point';
import { normalizeGroupName } from '@/utils/group_key';
import { PointAccessFields } from '../shared/point_access_fields';
import { DERIVED_KIND_LABELS, newDerivedPoint } from './point';
import { useDerivedFormula } from './use_formula';

export interface DerivedPointsEditorHandle {
    create: () => void;
    edit: (point: DerivedPoint) => void;
}

interface DerivedPointsEditorProps {
    ref?: Ref<DerivedPointsEditorHandle>;
    points: readonly DerivedPoint[];
    /** 可作为输入的物理点位。 */
    sourceOptions: readonly { value: string; label: string }[];
    groups: readonly string[];
    editable: boolean;
    saving: boolean;
    /** 保存完整的派生值列表，失败时抛出以保留编辑弹窗。 */
    onSave: (points: DerivedPoint[]) => Promise<unknown>;
}
const KIND_OPTIONS = Object.entries(DERIVED_KIND_LABELS).map(([value, label]) => ({
    value,
    label,
}));
/** 派生值编辑弹窗：列表、排序和删除由协议主表统一管理。 */
export function DerivedPointsEditor({
    ref,
    points,
    sourceOptions,
    groups,
    editable,
    saving,
    onSave,
}: DerivedPointsEditorProps) {
    const [form] = useForm<DerivedPoint>();
    const [editing, setEditing] = useState(false);
    const kind = useWatch('kind', form);
    const unitMode = useWatch('unitMode', form);
    const dataType = useWatch('dataType', form) as DerivedPoint['dataType'];
    const inputs = useWatch('inputs', form) as DerivedPoint['inputs'] | undefined;
    const currentId = useWatch('id', form);
    const options = useMemo(
        () => [
            ...sourceOptions,
            ...points
                .filter((point) => point.id !== currentId)
                .map((point) => ({ value: point.id, label: `${point.name}（派生）` })),
        ],
        [sourceOptions, points, currentId]
    );
    const {
        expressionRules,
        validateFormula,
        testFormula,
        formulaVariables,
        invalidateTest,
        checkExpression,
        testValues,
        setTestValues,
        testResult,
        testing,
    } = useDerivedFormula(form, inputs, options);
    const groupOptions = useMemo(
        () =>
            Array.from(
                new Set(
                    [...groups, ...points.map((point) => normalizeGroupName(point.group))].filter(
                        Boolean
                    )
                )
            ).map((value) => ({ value })),
        [groups, points]
    );
    const edit = (point?: DerivedPoint) => {
        invalidateTest();
        setTestValues({});
        form.resetFields();
        const values = point ?? newDerivedPoint();
        form.setFieldsValue({
            ...values,
            dataType: derivedDataType(values),
            rounding: isDerivedInteger(derivedDataType(values))
                ? (values.rounding ?? 'round')
                : undefined,
            group: normalizeGroupName(values.group) || undefined,
        });
        setEditing(true);
    };
    useImperativeHandle(ref, () => ({ create: () => edit(), edit }));
    const submit = async () => {
        const values = await form.validateFields();
        values.valueType = derivedDataType(values) === 'BOOL' ? 'boolean' : 'number';
        if (!isDerivedInteger(derivedDataType(values))) values.rounding = undefined;
        if (values.kind !== 'expression') {
            values.expression = undefined;
        } else values.windowSeconds = undefined;
        if (values.unitMode === 'fixed') values.unitRules = [];
        const result = derivedPointSchema.safeParse(values);
        if (!result.success) {
            form.setFields(
                result.error.issues.map((issue) => ({
                    name: issue.path as Parameters<typeof form.setFields>[0][number]['name'],
                    errors: [issue.message],
                }))
            );
            toast.danger(result.error.issues[0]?.message ?? '配置无效');
            return;
        }
        const saved = result.data;
        await onSave(
            points.some((point) => point.id === saved.id)
                ? points.map((point) => (point.id === saved.id ? saved : point))
                : [...points, saved]
        );
        setEditing(false);
    };
    return (
        <FormModal
            title={points.some((point) => point.id === currentId) ? '编辑派生值' : '新增派生值'}
            confirmLoading={saving}
            open={editing}
            onCancel={() => setEditing(false)}
            afterClose={invalidateTest}
            onOk={submit}
        >
            <Form
                form={form}
                disabled={!editable || saving}
                onValuesChange={(changed: Partial<DerivedPoint>) => {
                    if (changed.dataType) {
                        form.setFieldsValue({
                            valueType: changed.dataType === 'BOOL' ? 'boolean' : 'number',
                            rounding: isDerivedInteger(changed.dataType)
                                ? (form.getFieldValue('rounding') ?? 'round')
                                : undefined,
                        });
                    }
                    if (
                        changed.kind &&
                        changed.kind !== 'expression' &&
                        derivedDataType(form.getFieldsValue(true)) === 'BOOL'
                    ) {
                        form.setFieldsValue({
                            valueType: 'number',
                            dataType: 'FLOAT64',
                            rounding: undefined,
                        });
                    }
                    invalidateTest();
                }}
            >
                <Field name="id" hidden>
                    <Input />
                </Field>
                <Field name="valueType" hidden>
                    <Input />
                </Field>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Field name="name" label="名称" rules={[{ required: true }]}>
                        <Input maxLength={100} />
                    </Field>
                    <Field
                        name="group"
                        label="分组"
                        tooltip="选择已有组或输入新组；留空为未分组，也可拖动到其他组"
                    >
                        <AutoComplete
                            allowClear
                            options={groupOptions}
                            placeholder="选择或输入分组"
                            filterOption={(input, option) =>
                                (option?.value ?? '').toLowerCase().includes(input.toLowerCase())
                            }
                        />
                    </Field>
                    <Field name="unitMode" label="单位方式">
                        <Select
                            options={[
                                { value: 'fixed', label: '固定单位' },
                                { value: 'conditional', label: '条件单位' },
                            ]}
                        />
                    </Field>
                    <Field
                        name="unit"
                        label={unitMode === 'conditional' ? '默认单位（均不匹配时）' : '单位'}
                    >
                        <Input maxLength={32} />
                    </Field>
                    <Field name="kind" label="计算方式">
                        <Select options={KIND_OPTIONS} />
                    </Field>
                    <Field
                        name="dataType"
                        label="数据类型"
                        rules={[{ required: true }]}
                        tooltip="整数采用固定 bit 位宽，浮点采用 IEEE 754 binary32 / binary64。转换后的值用于上报和后续计算；越界时无效。"
                    >
                        <Select
                            options={DERIVED_DATA_TYPES.map((value) => ({
                                value,
                                label:
                                    value === 'BOOL'
                                        ? 'BOOL（布尔值）'
                                        : value.startsWith('FLOAT')
                                          ? `${value}（IEEE 754，${value.slice(5)} bit）`
                                          : `${value}（${value.startsWith('UINT') ? '无符号' : '有符号'}，${value.replace(/^\D+/, '')} bit）`,
                                disabled: value === 'BOOL' && kind !== 'expression',
                            }))}
                        />
                    </Field>
                    {dataType && isDerivedInteger(dataType) && (
                        <Field
                            name="rounding"
                            label="小数处理"
                            tooltip="先处理小数再检查范围；四舍五入的半值远离零（-1.5 → -2），截断向零（-1.9 → -1）。公式仍采用 double 精度。"
                        >
                            <RadioGroup
                                options={[
                                    { value: 'round', label: '四舍五入' },
                                    { value: 'truncate', label: '向零截断' },
                                ]}
                            />
                        </Field>
                    )}
                </div>
                <FieldList name="inputs">
                    {(fields, { add, remove }) => (
                        <div className="mb-4">
                            <div className="mb-2 grid grid-cols-[100px_minmax(0,1fr)_56px] gap-2 text-sm text-secondary">
                                <span>
                                    <span className="mr-1 text-danger">*</span>变量名
                                </span>
                                <span>
                                    <span className="mr-1 text-danger">*</span>输入点位
                                </span>
                                <span />
                            </div>
                            {fields.map((field) => (
                                <div
                                    key={field.key}
                                    className="grid grid-cols-[100px_minmax(0,1fr)_auto] items-start gap-2"
                                >
                                    <Field
                                        name={[field.name, 'alias']}
                                        className="!mb-3"
                                        rules={[{ required: true, message: '请输入变量名' }]}
                                    >
                                        <Input placeholder="x1" />
                                    </Field>
                                    <Field
                                        name={[field.name, 'pointId']}
                                        className="!mb-3"
                                        rules={[{ required: true, message: '请选择输入点位' }]}
                                    >
                                        <Select
                                            showSearch
                                            placeholder="选择输入点位"
                                            options={options}
                                        />
                                    </Field>
                                    <Button
                                        variant="outline"
                                        isDisabled={fields.length <= 1}
                                        onPress={() => remove(field.name)}
                                    >
                                        移除
                                    </Button>
                                </div>
                            ))}
                            <Button
                                variant="outline"
                                isDisabled={fields.length >= 16}
                                onPress={() => add({ alias: `x${fields.length + 1}`, pointId: '' })}
                            >
                                添加输入
                            </Button>
                        </div>
                    )}
                </FieldList>
                {kind !== 'expression' && (
                    <Field name="sourceAlias" label="窗口计算输入" rules={[{ required: true }]}>
                        <Select
                            options={(inputs ?? []).map((input) => ({
                                value: input.alias,
                                label: input.alias,
                            }))}
                        />
                    </Field>
                )}
                {kind === 'expression' ? (
                    <Field
                        name="expression"
                        label="计算公式"
                        dependencies={['inputs']}
                        validateTrigger="onBlur"
                        tooltip="输入时可补全变量与函数（数学、三角、工程、位运算、BCD 等），“展开编辑器”可查看函数库、插入函数并试算；标注“需新版边缘固件”的扩展函数在边缘链路上需节点固件支持。例如 if(x > 10, x * 2, 0)。"
                        rules={expressionRules}
                    >
                        <FormulaEditor
                            label="计算公式"
                            variables={formulaVariables}
                            disabled={!editable || saving}
                            validate={validateFormula}
                            test={testFormula('expression')}
                            edgeFirmwareNotice
                        />
                    </Field>
                ) : (
                    <Field
                        name="windowSeconds"
                        label="滑动窗口（秒）"
                        rules={[{ required: true }]}
                        tooltip="平均值采用窗口内有效采样的算术平均。"
                    >
                        <NumberInput min={1} max={86400} className="w-full" />
                    </Field>
                )}
                <Field
                    name="maxAgeSeconds"
                    label="输入有效期（秒）"
                    rules={[{ required: true }]}
                    tooltip="输入缺失或超时，结果显示无效，不按 0 计算。"
                >
                    <NumberInput min={1} max={86400} className="w-full" />
                </Field>
                {unitMode === 'conditional' && (
                    <>
                        <SectionDivider>
                            <span className="inline-flex items-center gap-1.5">
                                单位条件
                                <HelpTip title="按顺序使用第一条成立的条件；单位切换不自动换算数值，需要在数值公式中处理。" />
                            </span>
                        </SectionDivider>
                        <FieldList name="unitRules">
                            {(fields, { add, remove, move }) => (
                                <>
                                    <div className="mb-3">
                                        <SortableGroupList
                                            items={fields.map((field) => ({
                                                ...field,
                                                id: String(field.key),
                                            }))}
                                            minItemWidth={10000}
                                            disabled={!editable || saving}
                                            onReorder={async (orderedFields) => {
                                                const keys = fields.map((field) => field.key);
                                                orderedFields.forEach((field, index) => {
                                                    const from = keys.indexOf(field.key);
                                                    if (from !== index) {
                                                        move(from, index);
                                                        keys.splice(
                                                            index,
                                                            0,
                                                            keys.splice(from, 1)[0]
                                                        );
                                                    }
                                                });
                                                invalidateTest();
                                            }}
                                            renderItem={(field, dragHandle, index) => (
                                                <Panel
                                                    size="small"
                                                    title={`条件 ${index + 1}`}
                                                    extra={
                                                        <div className="inline-flex items-center gap-2">
                                                            {dragHandle}
                                                            <Button
                                                                variant="outline"
                                                                size="sm"
                                                                isDisabled={!editable || saving}
                                                                onPress={() => remove(field.name)}
                                                            >
                                                                移除
                                                            </Button>
                                                        </div>
                                                    }
                                                >
                                                    <Field
                                                        name={[field.name, 'condition']}
                                                        label="条件表达式"
                                                        dependencies={['inputs']}
                                                        validateTrigger="onBlur"
                                                        rules={expressionRules}
                                                    >
                                                        <FormulaEditor
                                                            label={`条件 ${index + 1} 表达式`}
                                                            variables={formulaVariables}
                                                            placeholder="例如 mode == 1"
                                                            singleLine
                                                            disabled={!editable || saving}
                                                            validate={validateFormula}
                                                            edgeFirmwareNotice
                                                            test={testFormula('condition')}
                                                        />
                                                    </Field>
                                                    <Field
                                                        name={[field.name, 'unit']}
                                                        label="匹配时单位"
                                                    >
                                                        <Input
                                                            aria-label={`条件 ${index + 1} 匹配时单位`}
                                                            maxLength={32}
                                                        />
                                                    </Field>
                                                </Panel>
                                            )}
                                        />
                                    </div>
                                    <Button
                                        variant="outline"
                                        isDisabled={!editable || saving || fields.length >= 8}
                                        onPress={() => add({ condition: '', unit: '' })}
                                    >
                                        添加单位条件
                                    </Button>
                                </>
                            )}
                        </FieldList>
                    </>
                )}
                {(kind === 'expression' || unitMode === 'conditional') && (
                    <Panel
                        size="small"
                        title={
                            <span className="inline-flex items-center gap-1.5">
                                手动校验
                                <HelpTip title="填写各变量的测试值，使用与后台计算相同的规则校验；不会保存配置或写入设备。布尔输入用 0 / 1 表示。" />
                            </span>
                        }
                        className="my-4"
                    >
                        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                            {Array.from(new Set((inputs ?? []).map((input) => input.alias))).map(
                                (alias) => (
                                    <label
                                        key={alias}
                                        htmlFor={`expression-test-${currentId}-${alias}`}
                                        className="flex flex-col gap-1"
                                    >
                                        <span>{alias || '未命名变量'} 的测试值</span>
                                        <NumberInput
                                            id={`expression-test-${currentId}-${alias}`}
                                            aria-label={`${alias || '未命名变量'} 的测试值`}
                                            value={testValues[alias] ?? null}
                                            className="w-full"
                                            onChange={(value) => {
                                                invalidateTest();
                                                setTestValues((current) => ({
                                                    ...current,
                                                    [alias]: value,
                                                }));
                                            }}
                                        />
                                    </label>
                                )
                            )}
                        </div>
                        <Button
                            variant="outline"
                            className="mt-3"
                            isPending={testing}
                            onPress={checkExpression}
                        >
                            试算公式
                        </Button>
                        {testResult && (
                            <div role="status" aria-live="polite">
                                <Notice
                                    className="mt-3"
                                    showIcon
                                    type={testResult.ok ? 'success' : 'error'}
                                    title={testResult.text}
                                />
                            </div>
                        )}
                    </Panel>
                )}
                <PointAccessFields />
            </Form>
        </FormModal>
    );
}
