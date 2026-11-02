import {
    autocompletion,
    type Completion,
    type CompletionContext,
    type CompletionResult,
    completionStatus,
} from '@codemirror/autocomplete';
import { StreamLanguage, type StringStream } from '@codemirror/language';
import { type Diagnostic, linter } from '@codemirror/lint';
import CodeMirror, { EditorState, EditorView, Prec, type ViewUpdate } from '@uiw/react-codemirror';
import { Form, theme } from 'antd';
import { useCallback, useMemo, useRef, useState } from 'react';
import {
    FORMULA_BINARY_OPERATORS,
    FORMULA_CONSTANTS,
    FORMULA_FUNCTIONS,
    FORMULA_MAX_LENGTH,
    findFormulaIssue,
} from '@/utils/formula';

const FUNCTION_NAMES = new Set<string>(FORMULA_FUNCTIONS.map((item) => item.name));
const CONSTANT_NAMES = new Set<string>(FORMULA_CONSTANTS);
const OPERATOR_CHARACTERS = new Set(FORMULA_BINARY_OPERATORS.join('').split('').concat('!'));

/** 公式高亮：函数、布尔常量、变量、数值、运算符与括号。 */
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

const basicSetup = {
    lineNumbers: false,
    foldGutter: false,
    highlightActiveLine: false,
    highlightActiveLineGutter: false,
    autocompletion: false,
    searchKeymap: false,
};

interface FormulaEditorProps {
    value?: string;
    onChange?: (value: string) => void;
    /** 可引用的变量（同步规则为 x，派生值为输入别名）。 */
    variables: readonly string[];
    /** 无障碍名称。 */
    label: string;
    disabled?: boolean;
    placeholder?: string;
    /** 单行输入（条件表达式）；多行公式默认 3 行高。 */
    singleLine?: boolean;
    /** 后端校验（validate-expression）；抛出的错误标注在编辑器内。 */
    validate?: (expression: string) => Promise<void>;
    /** Form.Item 注入的字段 id，供标签关联。 */
    id?: string;
}

/**
 * 共享公式编辑器（CodeMirror 6）：语法高亮、变量与内置函数补全、括号匹配，
 * 本地语法定位与后端校验结果标注在出错位置。作为 AntD Form.Item 的受控子组件使用。
 */
export function FormulaEditor({
    value = '',
    onChange,
    variables,
    label,
    disabled = false,
    placeholder,
    singleLine = false,
    validate,
    id,
}: FormulaEditorProps) {
    const { token } = theme.useToken();
    const ariaInvalid = Form.Item.useStatus().status === 'error';
    const [focused, setFocused] = useState(false);
    const validateRef = useRef(validate);
    validateRef.current = validate;
    const variableKey = variables.join('\u0000');
    const extensions = useMemo(() => {
        const names = variableKey ? variableKey.split('\u0000') : [];
        const options: Completion[] = [
            ...names.map((name) => ({ label: name, type: 'variable', detail: '变量', boost: 2 })),
            ...FORMULA_FUNCTIONS.map((item) => ({
                label: item.name,
                type: 'function',
                detail: item.detail,
                info: item.info,
                // 插入成对括号并把光标放在括号内。
                apply: (view: EditorView, _completion: Completion, from: number, to: number) =>
                    view.dispatch({
                        changes: { from, to, insert: `${item.name}()` },
                        selection: { anchor: from + item.name.length + 1 },
                    }),
                boost: 1,
            })),
            ...FORMULA_CONSTANTS.map((name) => ({ label: name, type: 'constant' })),
        ];
        const complete = (context: CompletionContext): CompletionResult | null => {
            const word = context.matchBefore(/[A-Za-z_][A-Za-z0-9_]*/);
            if (!word && !context.explicit) return null;
            return { from: word?.from ?? context.pos, options, validFor: /^[A-Za-z0-9_]*$/ };
        };
        return [
            formulaLanguage,
            autocompletion({ override: [complete], icons: false }),
            linter(
                async (view): Promise<Diagnostic[]> => {
                    const text = view.state.doc.toString();
                    if (!text.trim()) return [];
                    const issue = findFormulaIssue(text, names);
                    // 末尾缺失（如缺右括号）标在最后一个字符上，便于看到并悬停查看原因。
                    if (issue)
                        return [
                            {
                                from:
                                    issue.to > issue.from
                                        ? issue.from
                                        : Math.max(0, issue.from - 1),
                                to: issue.to > issue.from ? issue.to : Math.max(issue.from, 1),
                                severity: 'error',
                                message: issue.message,
                            },
                        ];
                    const check = validateRef.current;
                    if (!check) return [];
                    try {
                        await check(text.trim());
                        return [];
                    } catch (error) {
                        return [
                            {
                                from: 0,
                                to: text.length,
                                severity: 'error',
                                message: error instanceof Error ? error.message : '公式无效',
                            },
                        ];
                    }
                },
                { delay: 300 }
            ),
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
                ...(ariaInvalid ? { 'aria-invalid': 'true' } : {}),
            }),
            // Esc 只关闭补全列表，不冒泡到外层弹窗（FormModal 会因 Esc 关闭整个表单）。
            Prec.highest(
                EditorView.domEventHandlers({
                    keydown: (event, view) => {
                        if (event.key === 'Escape' && completionStatus(view.state) !== null)
                            event.stopPropagation();
                        return false;
                    },
                })
            ),
            ...(singleLine ? [] : [EditorView.lineWrapping]),
        ];
    }, [variableKey, label, singleLine, id, ariaInvalid]);
    const editorTheme = useMemo(
        () =>
            EditorView.theme({
                '&': {
                    backgroundColor: disabled
                        ? token.colorBgContainerDisabled
                        : token.colorBgContainer,
                    color: disabled ? token.colorTextDisabled : token.colorText,
                    fontSize: `${token.fontSize}px`,
                },
                '&.cm-focused': { outline: 'none' },
                '.cm-content': {
                    fontFamily: 'ui-monospace, SFMono-Regular, Consolas, monospace',
                    padding: `${token.paddingXXS}px 0`,
                    minHeight: singleLine ? 'auto' : `${token.fontSize * 1.6 * 3}px`,
                },
                '.cm-line': { padding: `0 ${token.paddingSM - 1}px` },
                '.cm-placeholder': { color: token.colorTextPlaceholder },
                '.cm-tooltip': {
                    border: `1px solid ${token.colorBorderSecondary}`,
                    backgroundColor: token.colorBgElevated,
                    borderRadius: `${token.borderRadiusSM}px`,
                },
            }),
        [disabled, singleLine, token]
    );
    const borderColor = ariaInvalid
        ? token.colorError
        : focused
          ? token.colorPrimary
          : token.colorBorder;
    const update = useCallback((change: ViewUpdate) => {
        if (change.focusChanged) setFocused(change.view.hasFocus);
    }, []);
    return (
        <div
            style={{
                border: `1px solid ${borderColor}`,
                borderRadius: token.borderRadius,
                overflow: 'hidden',
                boxShadow:
                    focused && !ariaInvalid ? `0 0 0 2px ${token.controlOutline}` : undefined,
            }}
        >
            <CodeMirror
                value={value}
                basicSetup={basicSetup}
                extensions={extensions}
                theme={editorTheme}
                placeholder={placeholder}
                readOnly={disabled}
                editable={!disabled}
                onChange={onChange}
                onUpdate={update}
            />
        </div>
    );
}
