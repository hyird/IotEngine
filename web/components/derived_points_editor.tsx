import {
    Alert,
    App,
    AutoComplete,
    Button,
    Card,
    Divider,
    Form,
    Input,
    InputNumber,
    Radio,
    Select,
    Space,
} from 'antd';
import type { Ref } from 'react';
import { useImperativeHandle, useMemo, useRef, useState } from 'react';
import { FormModal } from '@/components/form_modal';
import { FormulaEditor } from '@/components/formula_editor';
import { HelpTip } from '@/components/help_tip';
import { PointAccessFields } from '@/components/point_access_fields';
import { SortableGroupList } from '@/components/sortable_group_list';
import {
    convertDerivedOutput,
    DERIVED_DATA_TYPES,
    derivedDataType,
    isDerivedInteger,
    type DerivedOutputConfig,
} from '@/utils/derived_point';
import { FORMULA_BASIC_LEVEL, FORMULA_EDGE_FIRMWARE_NOTICE } from '@/utils/formula';
import { normalizeGroupName } from '@/utils/group_key';

export interface DerivedPointValue extends DerivedOutputConfig {
    id: string;
    name: string;
    group?: string;
    unit?: string;
    unitMode: 'fixed' | 'conditional';
    unitRules?: { condition: string; unit: string }[];
    sourceAlias?: string;
    kind: 'expression' | 'average' | 'minimum' | 'maximum';
    expression?: string;
    inputs: { alias: string; pointId: string }[];
    windowSeconds?: number;
    maxAgeSeconds: number;
    visible: boolean;
}

export interface DerivedPointTestRequest {
    expression: string;
    inputs: { alias: string; value: number }[];
    unit: string;
    unitRules: { condition: string; unit: string }[];
}

export interface DerivedPointTestResult {
    value: number;
    unit: string;
    /** 命中的单位条件序号（从 1 开始），0 表示使用默认单位。 */
    matchedRule: number;
    /** 公式与单位条件所需的公式函数级别；大于 1 时边缘节点计算需新版固件。 */
    requiredFunctionLevel: number;
}

/** 与 zod `safeParse` 结果同形，问题路径定位到表单字段。 */
export type DerivedPointValidation =
    | { success: true; data: DerivedPointValue }
    | { success: false; error: { issues: { path: PropertyKey[]; message: string }[] } };

export interface DerivedPointsEditorHandle {
    create: () => void;
    edit: (point: DerivedPointValue) => void;
}

interface DerivedPointsEditorProps {
    ref?: Ref<DerivedPointsEditorHandle>;
    points: readonly DerivedPointValue[];
    /** 可作为输入的物理点位。 */
    sourceOptions: readonly { value: string; label: string }[];
    groups: readonly string[];
    editable: boolean;
    saving: boolean;
    /** 保存完整的派生值列表，失败时抛出以保留编辑弹窗。 */
    onSave: (points: DerivedPointValue[]) => Promise<unknown>;
    validatePoint: (point: DerivedPointValue) => DerivedPointValidation;
    /** 校验公式语法与变量绑定，无效时抛出带原因的错误。 */
    validateExpression: (
        expression: string,
        aliases: string[],
        signal?: AbortSignal
    ) => Promise<void>;
    testExpression: (request: DerivedPointTestRequest) => Promise<DerivedPointTestResult>;
}

const KIND_LABELS: Record<DerivedPointValue['kind'], string> = {
    expression: '表达式 / 条件',
    average: '窗口平均值',
    minimum: '窗口最小值',
    maximum: '窗口最大值',
};

const KIND_OPTIONS = Object.entries(KIND_LABELS).map(([value, label]) => ({ value, label }));

const newDerivedPoint = (): DerivedPointValue => ({
    id: crypto.randomUUID(),
    name: '',
    group: undefined,
    kind: 'expression',
    expression: 'x',
    unitMode: 'fixed',
    unit: '',
    valueType: 'number',
    inputs: [{ alias: 'x', pointId: '' }],
    maxAgeSeconds: 300,
    visible: true,
});

/** 派生值编辑弹窗：列表、排序和删除由协议主表统一管理。 */
export function DerivedPointsEditor({
    ref,
    points,
    sourceOptions,
    groups,
    editable,
    saving,
    onSave,
    validatePoint,
    validateExpression,
    testExpression,
}: DerivedPointsEditorProps) {
    const { message } = App.useApp();
    const [form] = Form.useForm<DerivedPointValue>();
    const [editing, setEditing] = useState(false);
    const [testValues, setTestValues] = useState<Record<string, number | null>>({});
    const [testResult, setTestResult] = useState<{ ok: boolean; text: string }>();
    const [testing, setTesting] = useState(false);
    const testRevision = useRef(0);
    const kind = Form.useWatch('kind', form);
    const unitMode = Form.useWatch('unitMode', form);
    const dataType = Form.useWatch('dataType', form) as DerivedPointValue['dataType'];
    const inputs = Form.useWatch('inputs', form) as DerivedPointValue['inputs'] | undefined;
    const currentId = Form.useWatch('id', form);
    const invalidateTest = () => {
        testRevision.current += 1;
        setTesting(false);
        setTestResult(undefined);
    };
    const checkExpression = async () => {
        const revision = ++testRevision.current;
        setTestResult(undefined);
        setTesting(true);
        try {
            const values: DerivedPointValue = form.getFieldsValue(true);
            const samples = (values.inputs ?? []).map((input) => {
                const value = testValues[input.alias];
                if (value == null || !Number.isFinite(value))
                    throw new Error(`请填写变量 ${input.alias || '（未命名）'} 的测试值`);
                return { alias: input.alias, value };
            });
            const result = await testExpression({
                expression: values.kind === 'expression' ? (values.expression ?? '') : '0',
                inputs: samples,
                unit: values.unit ?? '',
                unitRules: values.unitMode === 'conditional' ? (values.unitRules ?? []) : [],
            });
            if (revision !== testRevision.current) return;
            const resultValue =
                values.kind === 'expression' ? convertDerivedOutput(result.value, values) : '';
            const unitResult = `${result.unit || '无单位'}${values.unitMode === 'conditional' ? (result.matchedRule ? `（命中条件 ${result.matchedRule}）` : '（默认单位）') : ''}`;
            const level =
                result.requiredFunctionLevel > FORMULA_BASIC_LEVEL
                    ? `；使用扩展函数，${FORMULA_EDGE_FIRMWARE_NOTICE}（边缘节点计算时需固件支持公式函数级别 ${result.requiredFunctionLevel}）`
                    : '';
            setTestResult({
                ok: true,
                text:
                    values.kind === 'expression'
                        ? `校验通过，计算结果：${resultValue}；单位：${unitResult}${level}`
                        : `单位条件校验通过：${unitResult}${level}。窗口统计结果由实际采样计算。`,
            });
        } catch (error) {
            if (revision === testRevision.current)
                setTestResult({
                    ok: false,
                    text: error instanceof Error ? error.message : '校验失败',
                });
        } finally {
            if (revision === testRevision.current) setTesting(false);
        }
    };
    const expressionRules = [
        {
            validator: async (_: unknown, value?: string) => {
                if (!value?.trim()) throw new Error('请输入表达式');
                const aliases = (
                    (form.getFieldValue('inputs') ?? []) as DerivedPointValue['inputs']
                )
                    .map((input) => input?.alias)
                    .filter((alias): alias is string => Boolean(alias));
                await validateExpression(value, aliases);
            },
        },
    ];
    const options = [
        ...sourceOptions,
        ...points
            .filter((point) => point.id !== currentId)
            .map((point) => ({ value: point.id, label: `${point.name}（派生）` })),
    ];
    const variableEntries = Array.from(
        new Map(
            (inputs ?? [])
                .filter((input) => Boolean(input?.alias))
                .map((input) => {
                    const point = options.find((option) => option.value === input.pointId);
                    return [input.alias, point ? `输入点位：${point.label}` : '未选择输入点位'];
                })
        )
    );
    const variableKey = JSON.stringify(variableEntries);
    const formulaVariables = useMemo(
        () =>
            (JSON.parse(variableKey) as [string, string][]).map(([name, description]) => ({
                name,
                description,
            })),
        [variableKey]
    );
    const validateFormula = (expression: string, signal: AbortSignal) =>
        validateExpression(
            expression,
            formulaVariables.map((variable) => variable.name),
            signal
        );
    const testFormula =
        (part: 'expression' | 'condition') =>
        async (expression: string, samples: DerivedPointTestRequest['inputs']) => {
            const values: DerivedPointValue = form.getFieldsValue(true);
            const whole = part === 'expression';
            const result = await testExpression({
                expression,
                inputs: samples,
                unit: whole ? (values.unit ?? '') : '',
                unitRules:
                    whole && values.unitMode === 'conditional' ? (values.unitRules ?? []) : [],
            });
            return {
                value: whole
                    ? convertDerivedOutput(result.value, values)
                    : String(result.value !== 0),
                unit: result.unit,
            };
        };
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
    const edit = (point?: DerivedPointValue) => {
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
        const result = validatePoint(values);
        if (!result.success) {
            form.setFields(
                result.error.issues.map((issue) => ({
                    name: issue.path as Parameters<typeof form.setFields>[0][number]['name'],
                    errors: [issue.message],
                }))
            );
            message.error(result.error.issues[0]?.message ?? '配置无效');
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
            onCancel={() => {
                invalidateTest();
                setEditing(false);
            }}
            onOk={submit}
        >
            <Form
                form={form}
                layout="vertical"
                disabled={!editable || saving}
                onValuesChange={(changed: Partial<DerivedPointValue>) => {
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
                <Form.Item name="id" hidden>
                    <Input />
                </Form.Item>
                <Form.Item name="valueType" hidden>
                    <Input />
                </Form.Item>
                <div className="grid grid-cols-1 gap-x-4 sm:grid-cols-2">
                    <Form.Item name="name" label="名称" rules={[{ required: true }]}>
                        <Input maxLength={100} />
                    </Form.Item>
                    <Form.Item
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
                    </Form.Item>
                    <Form.Item name="unitMode" label="单位方式">
                        <Select
                            options={[
                                { value: 'fixed', label: '固定单位' },
                                { value: 'conditional', label: '条件单位' },
                            ]}
                        />
                    </Form.Item>
                    <Form.Item
                        name="unit"
                        label={unitMode === 'conditional' ? '默认单位（均不匹配时）' : '单位'}
                    >
                        <Input maxLength={32} />
                    </Form.Item>
                    <Form.Item name="kind" label="计算方式">
                        <Select options={KIND_OPTIONS} />
                    </Form.Item>
                    <Form.Item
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
                    </Form.Item>
                    {dataType && isDerivedInteger(dataType) && (
                        <Form.Item
                            name="rounding"
                            label="小数处理"
                            tooltip="先处理小数再检查范围；四舍五入的半值远离零（-1.5 → -2），截断向零（-1.9 → -1）。公式仍采用 double 精度。"
                        >
                            <Radio.Group
                                options={[
                                    { value: 'round', label: '四舍五入' },
                                    { value: 'truncate', label: '向零截断' },
                                ]}
                            />
                        </Form.Item>
                    )}
                </div>
                <Form.List name="inputs">
                    {(fields, { add, remove }) => (
                        <div className="mb-4">
                            <div className="mb-2 grid grid-cols-[100px_minmax(0,1fr)_56px] gap-2 text-sm text-slate-700">
                                <span>
                                    <span className="mr-1 text-red-500">*</span>变量名
                                </span>
                                <span>
                                    <span className="mr-1 text-red-500">*</span>输入点位
                                </span>
                                <span />
                            </div>
                            {fields.map((field) => (
                                <div
                                    key={field.key}
                                    className="grid grid-cols-[100px_minmax(0,1fr)_auto] items-start gap-2"
                                >
                                    <Form.Item
                                        name={[field.name, 'alias']}
                                        className="!mb-3"
                                        rules={[{ required: true, message: '请输入变量名' }]}
                                    >
                                        <Input placeholder="x1" />
                                    </Form.Item>
                                    <Form.Item
                                        name={[field.name, 'pointId']}
                                        className="!mb-3"
                                        rules={[{ required: true, message: '请选择输入点位' }]}
                                    >
                                        <Select
                                            showSearch
                                            optionFilterProp="label"
                                            placeholder="选择输入点位"
                                            options={options}
                                        />
                                    </Form.Item>
                                    <Button
                                        disabled={fields.length <= 1}
                                        onClick={() => remove(field.name)}
                                    >
                                        移除
                                    </Button>
                                </div>
                            ))}
                            <Button
                                disabled={fields.length >= 16}
                                onClick={() => add({ alias: `x${fields.length + 1}`, pointId: '' })}
                            >
                                添加输入
                            </Button>
                        </div>
                    )}
                </Form.List>
                {kind !== 'expression' && (
                    <Form.Item name="sourceAlias" label="窗口计算输入" rules={[{ required: true }]}>
                        <Select
                            options={(inputs ?? []).map((input) => ({
                                value: input.alias,
                                label: input.alias,
                            }))}
                        />
                    </Form.Item>
                )}
                {kind === 'expression' ? (
                    <Form.Item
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
                    </Form.Item>
                ) : (
                    <Form.Item
                        name="windowSeconds"
                        label="滑动窗口（秒）"
                        rules={[{ required: true }]}
                        tooltip="平均值采用窗口内有效采样的算术平均。"
                    >
                        <InputNumber min={1} max={86400} className="w-full" />
                    </Form.Item>
                )}
                <Form.Item
                    name="maxAgeSeconds"
                    label="输入有效期（秒）"
                    rules={[{ required: true }]}
                    tooltip="输入缺失或超时，结果显示无效，不按 0 计算。"
                >
                    <InputNumber min={1} max={86400} className="w-full" />
                </Form.Item>
                {unitMode === 'conditional' && (
                    <>
                        <Divider titlePlacement="start">
                            <span className="inline-flex items-center gap-1.5">
                                单位条件
                                <HelpTip title="按顺序使用第一条成立的条件；单位切换不自动换算数值，需要在数值公式中处理。" />
                            </span>
                        </Divider>
                        <Form.List name="unitRules">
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
                                                <Card
                                                    size="small"
                                                    title={`条件 ${index + 1}`}
                                                    extra={
                                                        <Space>
                                                            {dragHandle}
                                                            <Button
                                                                size="small"
                                                                disabled={!editable || saving}
                                                                onClick={() => remove(field.name)}
                                                            >
                                                                移除
                                                            </Button>
                                                        </Space>
                                                    }
                                                >
                                                    <Form.Item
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
                                                    </Form.Item>
                                                    <Form.Item
                                                        name={[field.name, 'unit']}
                                                        label="匹配时单位"
                                                    >
                                                        <Input
                                                            aria-label={`条件 ${index + 1} 匹配时单位`}
                                                            maxLength={32}
                                                        />
                                                    </Form.Item>
                                                </Card>
                                            )}
                                        />
                                    </div>
                                    <Button
                                        disabled={!editable || saving || fields.length >= 8}
                                        onClick={() => add({ condition: '', unit: '' })}
                                    >
                                        添加单位条件
                                    </Button>
                                </>
                            )}
                        </Form.List>
                    </>
                )}
                {(kind === 'expression' || unitMode === 'conditional') && (
                    <Card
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
                                        <InputNumber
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
                        <Button className="mt-3" loading={testing} onClick={checkExpression}>
                            试算公式
                        </Button>
                        {testResult && (
                            <div role="status" aria-live="polite">
                                <Alert
                                    className="mt-3"
                                    showIcon
                                    type={testResult.ok ? 'success' : 'error'}
                                    title={testResult.text}
                                />
                            </div>
                        )}
                    </Card>
                )}
                <PointAccessFields />
            </Form>
        </FormModal>
    );
}
