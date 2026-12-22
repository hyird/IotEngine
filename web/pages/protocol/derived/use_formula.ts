import { useMemo, useRef, useState } from 'react';
import type { FormInstance } from '@/components/ui/form';
import { convertDerivedOutput, type DerivedPoint } from '@/utils/derived_point';
import { FORMULA_BASIC_LEVEL, FORMULA_EDGE_FIRMWARE_NOTICE } from '@/utils/formula';
import { useProtocolExpressionTest, validateProtocolExpression } from '../protocol.service';
import type { ExpressionTestRequest } from './expression.types';

export function useDerivedFormula(
    form: FormInstance<DerivedPoint>,
    inputs: DerivedPoint['inputs'] | undefined,
    options: readonly { value: string; label: string }[]
) {
    const { mutateAsync: testExpression } = useProtocolExpressionTest();
    const [testValues, setTestValues] = useState<Record<string, number | null>>({});
    const [testResult, setTestResult] = useState<{ ok: boolean; text: string }>();
    const [testing, setTesting] = useState(false);
    const testRevision = useRef(0);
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
            const values: DerivedPoint = form.getFieldsValue(true);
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
                const aliases = ((form.getFieldValue('inputs') ?? []) as DerivedPoint['inputs'])
                    .map((input) => input?.alias)
                    .filter((alias): alias is string => Boolean(alias));
                await validateProtocolExpression(value, aliases);
            },
        },
    ];
    const formulaVariables = useMemo(() => {
        const labels = new Map(options.map((point) => [point.value, point.label]));
        const variables = new Map<string, string>();
        for (const input of inputs ?? []) {
            if (!input?.alias) continue;
            const label = labels.get(input.pointId);
            variables.set(
                input.alias,
                label === undefined ? '未选择输入点位' : `输入点位：${label}`
            );
        }
        return Array.from(variables, ([name, description]) => ({ name, description }));
    }, [inputs, options]);
    const validateFormula = (expression: string, signal: AbortSignal) =>
        validateProtocolExpression(
            expression,
            formulaVariables.map((variable) => variable.name),
            signal
        );
    const testFormula =
        (part: 'expression' | 'condition') =>
        async (expression: string, samples: ExpressionTestRequest['inputs']) => {
            const values: DerivedPoint = form.getFieldsValue(true);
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
    return {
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
    };
}
