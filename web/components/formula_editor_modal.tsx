import { snippet } from '@codemirror/autocomplete';
import type { EditorView } from '@uiw/react-codemirror';
import { Alert, Button, Grid, InputNumber, Tabs, Typography, theme } from 'antd';
import type { ReactNode } from 'react';
import { useEffect, useId, useRef, useState } from 'react';
import { FORM_MODAL_BODY_PADDING_BLOCK, FormModal } from '@/components/form_modal';
import {
    FormulaCodeEditor,
    type FormulaValidate,
    type FormulaVariable,
} from '@/components/formula_code_editor';
import {
    FORMULA_CONSTANTS,
    FORMULA_EDGE_FIRMWARE_NOTICE,
    FORMULA_FUNCTION_CATEGORIES,
    FORMULA_FUNCTIONS,
    FORMULA_OPERATORS,
    type FormulaConstant,
    type FormulaFunction,
    type FormulaOperator,
    formulaFunctionEdgeNotice,
    formulaFunctionSignature,
    formulaFunctionSnippet,
    formulaOperatorRank,
} from '@/utils/formula';

/** 按测试值试算公式（后端 test-expression）；返回格式化后的结果与结果单位。 */
export type FormulaTest = (
    expression: string,
    inputs: { alias: string; value: number }[]
) => Promise<{ value: string; unit: string }>;

type CatalogItem =
    | { kind: 'function'; fn: FormulaFunction }
    | { kind: 'operator'; operator: FormulaOperator }
    | { kind: 'variable'; variable: FormulaVariable }
    | { kind: 'constant'; constant: FormulaConstant };

const itemKey = (item: CatalogItem) =>
    item.kind === 'function'
        ? `f:${item.fn.name}`
        : item.kind === 'operator'
          ? `o:${item.operator.symbol}:${item.operator.binding}`
          : item.kind === 'variable'
            ? `v:${item.variable.name}`
            : `c:${item.constant.name}`;

/** 派生值编辑器中扩展函数与常量的边缘固件标注；平台计算或基础函数为 undefined。 */
function edgeNotice(item: CatalogItem, edge: boolean) {
    if (!edge) return undefined;
    if (item.kind === 'function') return formulaFunctionEdgeNotice(item.fn) ?? undefined;
    if (item.kind === 'constant' && item.constant.level > 1) return FORMULA_EDGE_FIRMWARE_NOTICE;
    return undefined;
}

function describe(
    item: CatalogItem,
    edge: boolean
): { syntax: string; description: string; example?: string } {
    const notice = edgeNotice(item, edge);
    const suffix = notice ? `\n${notice}（边缘节点计算时需固件支持公式函数级别 2）` : '';
    switch (item.kind) {
        case 'function':
            return {
                syntax: formulaFunctionSignature(item.fn),
                description:
                    [
                        item.fn.description,
                        ...item.fn.params.map((param) => `${param.name}：${param.description}`),
                    ].join('\n') + suffix,
                example: item.fn.example,
            };
        case 'operator':
            return {
                syntax:
                    item.operator.binding === null
                        ? `${item.operator.symbol}a`
                        : `a ${item.operator.symbol} b`,
                description: `${item.operator.description}（优先级 ${formulaOperatorRank(item.operator)}，1 最先计算）`,
                example: item.operator.example,
            };
        case 'variable':
            return {
                syntax: item.variable.name,
                description: item.variable.description || '公式输入变量',
            };
        case 'constant':
            return { syntax: item.constant.name, description: item.constant.description + suffix };
    }
}

/** 在光标处插入目录项：函数带可 Tab 跳转的参数占位符，二元运算符两侧带空格。 */
function insertItem(view: EditorView, item: CatalogItem) {
    const { from, to } = view.state.selection.main;
    if (item.kind === 'function') snippet(formulaFunctionSnippet(item.fn))(view, null, from, to);
    else {
        const text =
            item.kind === 'operator'
                ? item.operator.binding === null
                    ? item.operator.symbol
                    : ` ${item.operator.symbol} `
                : item.kind === 'variable'
                  ? item.variable.name
                  : item.constant.name;
        view.dispatch({
            changes: { from, to, insert: text },
            selection: { anchor: from + text.length },
            scrollIntoView: true,
        });
    }
    view.focus();
}

interface FormulaEditorModalProps {
    open: boolean;
    /** 打开时的公式；确定后通过 onOk 写回，取消不改动。 */
    value: string;
    variables: readonly FormulaVariable[];
    label: string;
    singleLine?: boolean;
    validate?: FormulaValidate;
    test?: FormulaTest;
    /** 派生值编辑器：目录与说明标注需新版边缘固件的扩展函数；数据同步等平台计算不标注。 */
    edgeFirmwareNotice?: boolean;
    onOk: (value: string) => void;
    onCancel: () => void;
}

/**
 * 表达式编辑弹窗（对标 Kepware 表达式编辑器）：大号编辑区，下方函数 / 运算符 / 变量三栏目录
 * （窄屏为标签页）与说明区，双击或“插入”在光标处插入；测试区按变量测试值由后端试算。
 * 调用方每次打开时更换 key，草稿从 value 重新开始。
 */
export function FormulaEditorModal({
    open,
    value,
    variables,
    label,
    singleLine,
    validate,
    test,
    edgeFirmwareNotice = false,
    onOk,
    onCancel,
}: FormulaEditorModalProps) {
    const { token } = theme.useToken();
    const wide = Grid.useBreakpoint().md ?? false;
    const [draft, setDraft] = useState(value);
    const [selected, setSelected] = useState<CatalogItem>({
        kind: 'function',
        fn: FORMULA_FUNCTIONS[0],
    });
    const [samples, setSamples] = useState<Record<string, number | null>>({});
    const [result, setResult] = useState<{ ok: boolean; text: string }>();
    const [testing, setTesting] = useState(false);
    const testRevision = useRef(0);
    const viewRef = useRef<EditorView | null>(null);
    const sampleId = useId();
    const resultRef = useRef<HTMLDivElement>(null);
    // 结果出现时滚入滚动区可视范围，与固定的编辑区同屏。
    useEffect(() => {
        if (result) resultRef.current?.scrollIntoView({ block: 'nearest' });
    }, [result]);
    const insert = (item: CatalogItem) => {
        if (viewRef.current) insertItem(viewRef.current, item);
    };
    const invalidateTest = () => {
        testRevision.current += 1;
        setTesting(false);
        setResult(undefined);
    };
    const runTest = async () => {
        if (!test) return;
        const revision = ++testRevision.current;
        setResult(undefined);
        setTesting(true);
        try {
            const inputs = variables.map((variable) => {
                const sample = samples[variable.name];
                if (sample == null || !Number.isFinite(sample))
                    throw new Error(`请填写变量 ${variable.name} 的测试值`);
                return { alias: variable.name, value: sample };
            });
            const output = await test(draft.trim(), inputs);
            if (revision === testRevision.current)
                setResult({
                    ok: true,
                    text: `计算结果：${output.value}；结果单位：${output.unit || '无单位'}`,
                });
        } catch (error) {
            if (revision === testRevision.current)
                setResult({
                    ok: false,
                    text: error instanceof Error ? error.message : '试算失败',
                });
        } finally {
            if (revision === testRevision.current) setTesting(false);
        }
    };

    const entry = (item: CatalogItem, title: ReactNode, hint?: string) => {
        const active = itemKey(item) === itemKey(selected);
        return (
            <button
                key={itemKey(item)}
                type="button"
                aria-pressed={active}
                title="双击插入"
                onClick={() => setSelected(item)}
                onDoubleClick={() => insert(item)}
                className="flex w-full cursor-pointer items-center justify-between gap-2 border-0 text-left"
                style={{
                    padding: `2px ${token.paddingXS}px`,
                    borderRadius: token.borderRadiusSM,
                    background: active ? token.controlItemBgActive : 'transparent',
                    color: token.colorText,
                    fontFamily: token.fontFamilyCode,
                }}
            >
                <span className="truncate">{title}</span>
                {hint && (
                    <span
                        className="shrink-0"
                        style={{
                            color: token.colorTextTertiary,
                            fontFamily: token.fontFamily,
                            fontSize: token.fontSizeSM,
                        }}
                    >
                        {hint}
                    </span>
                )}
            </button>
        );
    };
    const heading = (text: string) => (
        <div
            key={`h:${text}`}
            style={{
                color: token.colorTextTertiary,
                fontSize: token.fontSizeSM,
                padding: `${token.paddingXXS}px ${token.paddingXS}px 0`,
            }}
        >
            {text}
        </div>
    );
    const panels = [
        {
            key: 'functions',
            label: '函数',
            children: FORMULA_FUNCTION_CATEGORIES.flatMap((category) => [
                heading(category.label),
                ...FORMULA_FUNCTIONS.filter((fn) => fn.category === category.key).map((fn) => {
                    const item: CatalogItem = { kind: 'function', fn };
                    return entry(
                        item,
                        formulaFunctionSignature(fn),
                        edgeNotice(item, edgeFirmwareNotice)
                    );
                }),
            ]),
        },
        {
            key: 'operators',
            label: '运算符',
            children: FORMULA_OPERATORS.map((operator) =>
                entry(
                    { kind: 'operator', operator },
                    operator.binding === null ? `${operator.symbol}a` : operator.symbol,
                    `${operator.description.split(/[：；]/)[0]} · 优先级 ${formulaOperatorRank(operator)}`
                )
            ),
        },
        {
            key: 'variables',
            label: '变量 / 点位',
            children: [
                ...variables.map((variable) =>
                    entry({ kind: 'variable', variable }, variable.name, variable.description)
                ),
                heading('常量'),
                ...FORMULA_CONSTANTS.map((constant) => {
                    const item: CatalogItem = { kind: 'constant', constant };
                    return entry(item, constant.name, edgeNotice(item, edgeFirmwareNotice));
                }),
            ],
        },
    ];
    const panelBox = (children: ReactNode) => (
        <div
            style={{
                padding: token.paddingXXS,
                border: `1px solid ${token.colorBorderSecondary}`,
                borderRadius: token.borderRadius,
            }}
        >
            {children}
        </div>
    );
    const doc = describe(selected, edgeFirmwareNotice);
    return (
        <FormModal
            open={open}
            title={`编辑${label}`}
            width={1080}
            okText="确定"
            onOk={() => onOk(draft)}
            onCancel={onCancel}
        >
            {/* 弹窗内容区是唯一滚动区域：编辑区吸顶，目录、说明与测试区按自然高度展开，公式与测试结果始终同屏。 */}
            <div>
                <div
                    className="sticky z-10 pb-4"
                    style={{
                        top: -FORM_MODAL_BODY_PADDING_BLOCK,
                        marginTop: -FORM_MODAL_BODY_PADDING_BLOCK,
                        paddingTop: FORM_MODAL_BODY_PADDING_BLOCK,
                        background: token.colorBgContainer,
                    }}
                >
                    <FormulaCodeEditor
                        value={draft}
                        onChange={(next) => {
                            setDraft(next);
                            invalidateTest();
                        }}
                        variables={variables}
                        label={label}
                        singleLine={singleLine}
                        validate={validate}
                        edgeFirmwareNotice={edgeFirmwareNotice}
                        minLines={wide ? 6 : 3}
                        autoFocus
                        onCreateEditor={(view) => {
                            viewRef.current = view;
                        }}
                    />
                </div>
                <div>
                    {wide ? (
                        <div className="grid grid-cols-3 gap-3">
                            {panels.map((panel) => (
                                <section key={panel.key} aria-label={panel.label}>
                                    <Typography.Text strong>{panel.label}</Typography.Text>
                                    <div className="mt-1">{panelBox(panel.children)}</div>
                                </section>
                            ))}
                        </div>
                    ) : (
                        <Tabs
                            size="small"
                            items={panels.map((panel) => ({
                                ...panel,
                                children: panelBox(panel.children),
                            }))}
                        />
                    )}
                    <div
                        className="mt-3 flex flex-wrap items-start justify-between gap-3"
                        style={{
                            padding: `${token.paddingXS}px ${token.paddingSM}px`,
                            borderRadius: token.borderRadius,
                            background: token.colorFillQuaternary,
                        }}
                        aria-live="polite"
                    >
                        <div className="min-w-0 flex-1">
                            <Typography.Text code>{doc.syntax}</Typography.Text>
                            <div
                                className="mt-1 whitespace-pre-line"
                                style={{ color: token.colorTextSecondary }}
                            >
                                {doc.description}
                            </div>
                            {doc.example && (
                                <div className="mt-1">
                                    示例：<Typography.Text code>{doc.example}</Typography.Text>
                                </div>
                            )}
                        </div>
                        <Button onClick={() => insert(selected)}>插入</Button>
                    </div>
                    {test && (
                        <section className="mt-4" aria-label="测试">
                            <Typography.Text strong>测试</Typography.Text>
                            <div className="mt-2 grid grid-cols-1 gap-3 sm:grid-cols-3">
                                {variables.map((variable) => (
                                    <label
                                        key={variable.name}
                                        htmlFor={`${sampleId}-${variable.name}`}
                                        className="flex flex-col gap-1"
                                    >
                                        <span className="truncate" title={variable.description}>
                                            <Typography.Text code>{variable.name}</Typography.Text>
                                            {variable.description ? ` ${variable.description}` : ''}
                                        </span>
                                        <InputNumber
                                            id={`${sampleId}-${variable.name}`}
                                            aria-label={`${variable.name} 的测试值`}
                                            value={samples[variable.name] ?? null}
                                            className="w-full"
                                            onChange={(sample) => {
                                                invalidateTest();
                                                setSamples((current) => ({
                                                    ...current,
                                                    [variable.name]:
                                                        typeof sample === 'number' ? sample : null,
                                                }));
                                            }}
                                        />
                                    </label>
                                ))}
                            </div>
                            <div ref={resultRef} className="mt-3 flex flex-wrap items-center gap-3">
                                <Button
                                    loading={testing}
                                    disabled={!draft.trim()}
                                    onClick={runTest}
                                >
                                    计算
                                </Button>
                                {result && (
                                    <Alert
                                        className="min-w-0 flex-1"
                                        showIcon
                                        type={result.ok ? 'success' : 'error'}
                                        title={result.text}
                                    />
                                )}
                            </div>
                        </section>
                    )}
                </div>
            </div>
        </FormModal>
    );
}
