import {
    autocompletion,
    type Completion,
    type CompletionContext,
    type CompletionResult,
    completionStatus,
    snippetCompletion,
} from '@codemirror/autocomplete';
import {
    HighlightStyle,
    StreamLanguage,
    type StringStream,
    syntaxHighlighting,
} from '@codemirror/language';
import { type Diagnostic, linter, lintGutter } from '@codemirror/lint';
import { tags } from '@lezer/highlight';
import CodeMirror, {
    EditorState,
    EditorView,
    hoverTooltip,
    Prec,
    StateEffect,
    StateField,
    showTooltip,
    type Tooltip,
    tooltips,
    type ViewUpdate,
} from '@uiw/react-codemirror';
import { theme, Typography } from 'antd';
import type { ReactNode } from 'react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
    FORMULA_CONSTANTS,
    FORMULA_EDGE_FIRMWARE_NOTICE,
    FORMULA_FUNCTIONS,
    FORMULA_MAX_LENGTH,
    FORMULA_OPERATORS,
    type FormulaConstant,
    type FormulaFunction,
    findFormulaFunction,
    findFormulaIssue,
    formulaCallAt,
    formulaFunctionEdgeNotice,
    formulaFunctionSignature,
    formulaFunctionSnippet,
    formulaLevel,
} from '@/utils/formula';

/** 公式可引用的变量；description 说明其对应的点位（名称、单位、类型）。 */
export interface FormulaVariable {
    name: string;
    description?: string;
}

/** 后端校验（validate-expression）；signal 在内容变化或卸载时取消，被拒绝时抛出原因。 */
export type FormulaValidate = (expression: string, signal: AbortSignal) => Promise<void>;

type ValidationState =
    | { status: 'empty' | 'checking' }
    | { status: 'valid'; extended: string[] }
    | { status: 'invalid'; message: string; line: number };

const FUNCTION_NAMES = new Set(FORMULA_FUNCTIONS.map((item) => item.name));
const CONSTANT_NAMES = new Set(FORMULA_CONSTANTS.map((item) => item.name));
const OPERATOR_CHARACTERS = new Set(FORMULA_OPERATORS.flatMap((item) => item.symbol.split('')));

const formulaLanguage = StreamLanguage.define<null>({
    name: 'formula',
    startState: () => null,
    token(stream: StringStream) {
        if (stream.eatSpace()) return null;
        if (stream.match(/^(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/)) return 'number';
        const word = stream.match(/^[A-Za-z_][A-Za-z0-9_]*/) as RegExpMatchArray | null;
        if (word) {
            if (CONSTANT_NAMES.has(word[0])) return 'atom';
            if (FUNCTION_NAMES.has(word[0])) return 'keyword';
            return 'variableName';
        }
        const next = stream.next();
        if (next === '(' || next === ')') return 'paren';
        if (next === ',') return 'punctuation';
        if (next !== undefined && OPERATOR_CHARACTERS.has(next)) {
            stream.eatWhile((character) => OPERATOR_CHARACTERS.has(character));
            return 'operator';
        }
        return 'invalid';
    },
});

const element = (tag: string, className: string, text?: string) => {
    const node = document.createElement(tag);
    node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
};

/** 说明面板：标题（签名）、说明与示例，用于补全说明与悬停。 */
function docNode(title: string, description: string, example?: string) {
    const root = element('div', 'cm-formula-doc');
    root.append(element('div', 'cm-formula-doc-title', title));
    root.append(element('div', 'cm-formula-doc-text', description));
    if (example) {
        const line = element('div', 'cm-formula-doc-text', '示例：');
        line.append(element('code', 'cm-formula-doc-code', example));
        root.append(line);
    }
    return root;
}

/** edge：派生值编辑器标注需新版边缘固件的扩展函数。 */
const functionDoc = (fn: FormulaFunction, edge: boolean) => {
    const notice = edge ? formulaFunctionEdgeNotice(fn) : null;
    return docNode(
        formulaFunctionSignature(fn),
        [
            fn.description,
            ...fn.params.map((param) => `${param.name}：${param.description}`),
            ...(notice ? [`${notice}（边缘节点计算时需固件支持公式函数级别 2）`] : []),
        ].join('\n'),
        fn.example
    );
};

const constantNotice = (constant: FormulaConstant, edge: boolean) =>
    edge && constant.level > 1 ? FORMULA_EDGE_FIRMWARE_NOTICE : undefined;

const constantDoc = (constant: FormulaConstant, edge: boolean) => {
    const notice = constantNotice(constant, edge);
    return docNode(
        constant.name,
        notice
            ? `${constant.description}\n${notice}（边缘节点计算时需固件支持公式函数级别 2）`
            : constant.description
    );
};

const variableDoc = (variable: FormulaVariable) =>
    docNode(`变量 ${variable.name}`, variable.description || '公式输入变量');

function signatureNode(fn: FormulaFunction, argument: number) {
    const root = element('div', 'cm-formula-doc');
    const title = element('div', 'cm-formula-doc-title', `${fn.name}(`);
    fn.params.forEach((param, index) => {
        if (param.optional) title.append('[');
        if (index > 0) title.append(', ');
        title.append(
            element(
                'span',
                index === argument ? 'cm-formula-param-active' : 'cm-formula-param',
                param.name
            )
        );
        if (param.optional) title.append(']');
    });
    title.append(')');
    root.append(title);
    const current = fn.params[argument];
    root.append(
        element(
            'div',
            'cm-formula-doc-text',
            current
                ? `${current.name}${current.optional ? '（可选）' : ''}：${current.description}`
                : '参数过多'
        )
    );
    return root;
}

function signatureTooltip(state: EditorState): Tooltip | null {
    const selection = state.selection.main;
    if (!selection.empty) return null;
    const call = formulaCallAt(state.doc.toString(), selection.head);
    if (!call) return null;
    return {
        pos: call.from,
        above: true,
        create: () => ({ dom: signatureNode(call.fn, call.argument) }),
    };
}

const setEditorFocus = StateEffect.define<boolean>();

/** 参数提示：编辑器聚焦且光标位于函数参数内时显示签名并高亮当前参数。 */
const signatureHelp = StateField.define<{ focused: boolean; tooltip: Tooltip | null }>({
    create: () => ({ focused: false, tooltip: null }),
    update: (value, transaction) => {
        const effect = transaction.effects.find((item) => item.is(setEditorFocus));
        const focused = effect ? effect.value : value.focused;
        if (!focused) return { focused, tooltip: null };
        return effect || transaction.docChanged || transaction.selection
            ? { focused, tooltip: signatureTooltip(transaction.state) }
            : value;
    },
    provide: (field) => [
        showTooltip.from(field, (value) => value.tooltip),
        EditorView.focusChangeEffect.of((_state, focusing) => setEditorFocus.of(focusing)),
    ],
});

function buildCompletions(variables: readonly FormulaVariable[], edge: boolean): Completion[] {
    return [
        ...variables.map((variable) => ({
            label: variable.name,
            type: 'variable',
            detail: variable.description,
            info: () => variableDoc(variable),
            boost: 2,
        })),
        ...FORMULA_FUNCTIONS.map((fn) => {
            const notice = edge ? formulaFunctionEdgeNotice(fn) : null;
            return snippetCompletion(formulaFunctionSnippet(fn), {
                label: fn.name,
                type: 'function',
                detail: notice
                    ? `${formulaFunctionSignature(fn)} · ${notice}`
                    : formulaFunctionSignature(fn),
                info: () => functionDoc(fn, edge),
                boost: 1,
            });
        }),
        ...FORMULA_CONSTANTS.map((constant) => ({
            label: constant.name,
            type: 'constant',
            detail: constantNotice(constant, edge),
            info: () => constantDoc(constant, edge),
        })),
    ];
}

const MULTI_LINE_SETUP = {
    foldGutter: false,
    autocompletion: false,
    searchKeymap: false,
    lintKeymap: false,
    syntaxHighlighting: false,
};
const SINGLE_LINE_SETUP = {
    ...MULTI_LINE_SETUP,
    lineNumbers: false,
    highlightActiveLine: false,
    highlightActiveLineGutter: false,
};

interface FormulaCodeEditorProps {
    value: string;
    onChange?: (value: string) => void;
    variables: readonly FormulaVariable[];
    /** 无障碍名称。 */
    label: string;
    disabled?: boolean;
    placeholder?: string;
    /** 单行输入（条件表达式）：无行号槽，Tab 移动焦点。 */
    singleLine?: boolean;
    validate?: FormulaValidate;
    /** Form.Item 注入的字段 id，供标签关联。 */
    id?: string;
    invalid?: boolean;
    /** 多行时的最少可见行数；编辑器随内容增高，不产生内部滚动（公式最长 512 字符）。 */
    minLines?: number;
    autoFocus?: boolean;
    onCreateEditor?: (view: EditorView) => void;
    onBlur?: () => void;
    /** 状态条右侧操作（如展开编辑器）。 */
    actions?: ReactNode;
    /** 派生值编辑器：标注需新版边缘固件的扩展函数（公式函数级别 2）；平台计算的编辑器不标注。 */
    edgeFirmwareNotice?: boolean;
}

/**
 * 公式代码编辑器（CodeMirror 6）：行号、语法着色、括号匹配与自动闭合、带说明的补全与函数 snippet、
 * 参数提示、悬停说明、本地语法与后端校验诊断，以及底部校验状态 / 字符数状态条。
 */
export function FormulaCodeEditor({
    value,
    onChange,
    variables,
    label,
    disabled = false,
    placeholder,
    singleLine = false,
    validate,
    id,
    invalid = false,
    minLines = 3,
    autoFocus,
    onCreateEditor,
    onBlur,
    actions,
    edgeFirmwareNotice = false,
}: FormulaCodeEditorProps) {
    const { token } = theme.useToken();
    const [focused, setFocused] = useState(false);
    const [validation, setValidation] = useState<ValidationState>({ status: 'empty' });
    const validateRef = useRef(validate);
    validateRef.current = validate;
    const pending = useRef<AbortController | null>(null);
    useEffect(() => () => pending.current?.abort(), []);
    const variableKey = JSON.stringify(variables);
    const extensions = useMemo(() => {
        const list = JSON.parse(variableKey) as FormulaVariable[];
        const names = list.map((variable) => variable.name);
        const options = buildCompletions(list, edgeFirmwareNotice);
        const complete = (context: CompletionContext): CompletionResult | null => {
            const word = context.matchBefore(/[A-Za-z_][A-Za-z0-9_]*/);
            if (!word && !context.explicit) return null;
            return { from: word?.from ?? context.pos, options, validFor: /^[A-Za-z0-9_]*$/ };
        };
        const hover = hoverTooltip((view, position) => {
            const line = view.state.doc.lineAt(position);
            const offset = position - line.from;
            let start = offset;
            let end = offset;
            while (start > 0 && /\w/.test(line.text[start - 1])) start -= 1;
            while (end < line.text.length && /\w/.test(line.text[end])) end += 1;
            const word = line.text.slice(start, end);
            if (!word || /^\d/.test(word)) return null;
            const fn = findFormulaFunction(word);
            const variable = list.find((item) => item.name === word);
            const constant = FORMULA_CONSTANTS.find((item) => item.name === word);
            const dom = fn
                ? functionDoc(fn, edgeFirmwareNotice)
                : variable
                  ? variableDoc(variable)
                  : constant
                    ? constantDoc(constant, edgeFirmwareNotice)
                    : null;
            if (!dom) return null;
            return { pos: line.from + start, end: line.from + end, create: () => ({ dom }) };
        });
        const lint = linter(
            async (view): Promise<Diagnostic[]> => {
                pending.current?.abort();
                pending.current = null;
                const state = view.state;
                const text = state.doc.toString();
                if (!text.trim()) {
                    setValidation({ status: 'empty' });
                    return [];
                }
                const issue = findFormulaIssue(text, names);
                if (issue) {
                    // 末尾缺失（如缺右括号）标在最后一个字符上，便于看到并悬停查看原因。
                    const from = issue.to > issue.from ? issue.from : Math.max(0, issue.from - 1);
                    const to = issue.to > issue.from ? issue.to : Math.max(issue.from, 1);
                    setValidation({
                        status: 'invalid',
                        message: issue.message,
                        line: state.doc.lineAt(from).number,
                    });
                    return [{ from, to, severity: 'error', message: issue.message }];
                }
                const extended = formulaLevel(text)?.extended ?? [];
                const check = validateRef.current;
                if (!check) {
                    setValidation({ status: 'valid', extended });
                    return [];
                }
                const controller = new AbortController();
                pending.current = controller;
                setValidation({ status: 'checking' });
                try {
                    await check(text.trim(), controller.signal);
                    if (controller.signal.aborted) return [];
                    setValidation({ status: 'valid', extended });
                    return [];
                } catch (error) {
                    if (controller.signal.aborted) return [];
                    const message = error instanceof Error ? error.message : '公式无效';
                    setValidation({ status: 'invalid', message, line: 1 });
                    return [{ from: 0, to: text.length, severity: 'error', message }];
                } finally {
                    if (pending.current === controller) pending.current = null;
                }
            },
            { delay: 300 }
        );
        return [
            formulaLanguage,
            autocompletion({ override: [complete], icons: false }),
            signatureHelp,
            hover,
            lint,
            ...(singleLine ? [] : [lintGutter(), EditorView.lineWrapping]),
            // 弹窗内容会裁剪溢出，提示层挂到 body 上。
            tooltips({ parent: document.body }),
            EditorView.updateListener.of((update) => {
                // 内容变化立即取消进行中的后端校验，等待防抖后重新校验。
                if (!update.docChanged) return;
                pending.current?.abort();
                pending.current = null;
                if (update.state.doc.toString().trim()) setValidation({ status: 'checking' });
            }),
            EditorState.transactionFilter.of((transaction) =>
                transaction.newDoc.length > FORMULA_MAX_LENGTH ||
                (singleLine && transaction.newDoc.lines > 1)
                    ? []
                    : transaction
            ),
            EditorView.contentAttributes.of({
                'aria-label': label,
                'aria-multiline': singleLine ? 'false' : 'true',
                ...(id ? { id } : {}),
                ...(invalid ? { 'aria-invalid': 'true' } : {}),
            }),
            // Esc 只关闭补全列表，不冒泡到外层弹窗（弹窗会因 Esc 关闭）。
            Prec.highest(
                EditorView.domEventHandlers({
                    keydown: (event, view) => {
                        if (event.key === 'Escape' && completionStatus(view.state) !== null)
                            event.stopPropagation();
                        return false;
                    },
                })
            ),
        ];
    }, [variableKey, label, singleLine, id, invalid, edgeFirmwareNotice]);
    const lineHeight = Math.round(token.fontSize * 1.6);
    const editorTheme = useMemo(() => {
        const monospace = token.fontFamilyCode;
        const docStyles = {
            '.cm-tooltip': {
                zIndex: 2000,
                border: `1px solid ${token.colorBorderSecondary}`,
                backgroundColor: token.colorBgElevated,
                color: token.colorText,
                borderRadius: `${token.borderRadiusSM}px`,
                boxShadow: token.boxShadowSecondary,
                fontSize: `${token.fontSizeSM}px`,
            },
            '.cm-tooltip.cm-tooltip-autocomplete > ul': { fontFamily: monospace },
            '.cm-tooltip-autocomplete ul li[aria-selected]': {
                backgroundColor: token.controlItemBgActive,
                color: token.colorText,
            },
            '.cm-completionDetail': { color: token.colorTextTertiary, marginLeft: '8px' },
            '.cm-completionInfo': { maxWidth: '320px', padding: 0 },
            '.cm-formula-doc': {
                padding: `${token.paddingXS}px ${token.paddingSM}px`,
                maxWidth: '320px',
            },
            '.cm-formula-doc-title': {
                fontFamily: monospace,
                fontWeight: 600,
                marginBottom: `${token.marginXXS}px`,
            },
            '.cm-formula-doc-text': { whiteSpace: 'pre-line', color: token.colorTextSecondary },
            '.cm-formula-doc-code': { fontFamily: monospace, color: token.colorText },
            '.cm-formula-param': { color: token.colorTextSecondary, fontWeight: 400 },
            '.cm-formula-param-active': {
                color: token.colorPrimary,
                fontWeight: 700,
                textDecoration: 'underline',
            },
            '.cm-diagnostic': { padding: `${token.paddingXXS}px ${token.paddingXS}px` },
            '.cm-diagnostic-error': { borderLeft: `3px solid ${token.colorError}` },
        };
        return [
            EditorView.theme({
                '&': {
                    backgroundColor: disabled
                        ? token.colorBgContainerDisabled
                        : token.colorBgContainer,
                    color: disabled ? token.colorTextDisabled : token.colorText,
                    fontSize: `${token.fontSize}px`,
                },
                '&.cm-focused': { outline: 'none' },
                '.cm-scroller': {
                    fontFamily: monospace,
                    lineHeight: `${lineHeight}px`,
                },
                '.cm-content': {
                    padding: '4px 0',
                    minHeight: singleLine ? 'auto' : `${lineHeight * minLines}px`,
                    caretColor: token.colorText,
                },
                '.cm-line': { padding: `0 ${token.paddingXS}px` },
                '.cm-gutters': {
                    backgroundColor: token.colorFillQuaternary,
                    color: token.colorTextQuaternary,
                    borderRight: `1px solid ${token.colorBorderSecondary}`,
                },
                '.cm-activeLine': { backgroundColor: 'transparent' },
                '&.cm-focused .cm-activeLine': { backgroundColor: token.colorFillQuaternary },
                '.cm-activeLineGutter': {
                    backgroundColor: 'transparent',
                    color: token.colorTextSecondary,
                },
                '&.cm-focused .cm-activeLineGutter': { backgroundColor: token.colorFillTertiary },
                '.cm-gutter-lint': { width: '12px' },
                '.cm-lint-marker': { width: '10px', height: '10px' },
                '.cm-placeholder': { color: token.colorTextPlaceholder },
                '.cm-matchingBracket, &.cm-focused .cm-matchingBracket': {
                    backgroundColor: token.colorPrimaryBg,
                    outline: `1px solid ${token.colorPrimaryBorder}`,
                    color: 'inherit',
                },
                '.cm-nonmatchingBracket, &.cm-focused .cm-nonmatchingBracket': {
                    backgroundColor: token.colorErrorBg,
                    color: token.colorError,
                },
                '.cm-lintRange-error': {
                    backgroundImage: 'none',
                    textDecoration: `underline wavy ${token.colorError}`,
                    textUnderlineOffset: '3px',
                },
                ...docStyles,
            }),
            syntaxHighlighting(
                HighlightStyle.define([
                    { tag: tags.number, color: token.orange7 },
                    { tag: tags.keyword, color: token.blue6, fontWeight: 600 },
                    { tag: tags.variableName, color: token.purple6 },
                    { tag: tags.atom, color: token.magenta6 },
                    { tag: tags.operator, color: token.cyan7 },
                    { tag: tags.paren, color: token.gold7 },
                    { tag: tags.punctuation, color: token.colorTextSecondary },
                    { tag: tags.invalid, color: token.colorError },
                ])
            ),
        ];
    }, [disabled, singleLine, token, lineHeight, minLines]);
    const borderColor = invalid
        ? token.colorError
        : focused
          ? token.colorPrimary
          : token.colorBorder;
    // @uiw/react-codemirror 在 onChange / onUpdate / basicSetup 引用变化时整体重配编辑器，
    // 会丢失进行中的 snippet 占位符，因此回调与配置保持稳定引用。
    const onChangeRef = useRef(onChange);
    onChangeRef.current = onChange;
    const change = useCallback((next: string) => onChangeRef.current?.(next), []);
    const update = useCallback((viewUpdate: ViewUpdate) => {
        if (viewUpdate.focusChanged) setFocused(viewUpdate.view.hasFocus);
    }, []);
    const status =
        validation.status === 'invalid' ? (
            <Typography.Text type="danger" ellipsis={{ tooltip: validation.message }}>
                第 {validation.line} 行：{validation.message}
            </Typography.Text>
        ) : validation.status === 'checking' ? (
            <Typography.Text type="secondary">校验中…</Typography.Text>
        ) : validation.status === 'valid' ? (
            edgeFirmwareNotice && validation.extended.length > 0 ? (
                <Typography.Text
                    type="warning"
                    ellipsis={{
                        tooltip: `边缘节点计算时需固件支持公式函数级别 2：${validation.extended.join('、')}`,
                    }}
                >
                    校验通过 · {FORMULA_EDGE_FIRMWARE_NOTICE}（{validation.extended.join('、')}）
                </Typography.Text>
            ) : (
                <Typography.Text type="success">校验通过</Typography.Text>
            )
        ) : (
            <Typography.Text type="secondary">未输入</Typography.Text>
        );
    return (
        <div
            style={{
                border: `1px solid ${borderColor}`,
                borderRadius: token.borderRadius,
                overflow: 'hidden',
                boxShadow: focused && !invalid ? `0 0 0 2px ${token.controlOutline}` : undefined,
            }}
        >
            <CodeMirror
                value={value}
                basicSetup={singleLine ? SINGLE_LINE_SETUP : MULTI_LINE_SETUP}
                indentWithTab={!singleLine}
                extensions={extensions}
                theme={editorTheme}
                placeholder={placeholder}
                readOnly={disabled}
                editable={!disabled}
                autoFocus={autoFocus}
                onChange={change}
                onUpdate={update}
                onCreateEditor={onCreateEditor}
                onBlur={onBlur}
            />
            <div
                className="flex items-center justify-between gap-2"
                style={{
                    minHeight: 24,
                    padding: `0 ${token.paddingXS}px`,
                    borderTop: `1px solid ${token.colorBorderSecondary}`,
                    backgroundColor: token.colorFillQuaternary,
                    fontSize: token.fontSizeSM,
                }}
                aria-live="polite"
            >
                <span className="min-w-0 flex-1 truncate">{status}</span>
                <span className="flex shrink-0 items-center gap-2">
                    <Typography.Text
                        type={value.length >= FORMULA_MAX_LENGTH ? 'warning' : 'secondary'}
                        style={{ fontSize: token.fontSizeSM }}
                    >
                        {value.length}/{FORMULA_MAX_LENGTH}
                    </Typography.Text>
                    {actions}
                </span>
            </div>
        </div>
    );
}
