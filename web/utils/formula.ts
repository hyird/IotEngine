/**
 * 公式语法：与后端 service/utils/expression.h 的求值器一致（运算符、优先级、函数与参数个数、
 * 512 字符 / 128 节点 / 24 层嵌套上限）。函数、运算符与常量的说明只在此维护一份，供编辑器高亮、
 * 补全、参数提示、悬停说明与表达式编辑弹窗使用；保存时仍以后端校验为准。
 */

export const FORMULA_MAX_LENGTH = 512;

export type FormulaFunctionCategory = 'logic' | 'compare' | 'math';

export const FORMULA_FUNCTION_CATEGORIES: readonly {
    key: FormulaFunctionCategory;
    label: string;
}[] = [
    { key: 'logic', label: '逻辑' },
    { key: 'compare', label: '比较' },
    { key: 'math', label: '数学' },
];

export interface FormulaFunction {
    name: string;
    category: FormulaFunctionCategory;
    params: readonly { name: string; description: string }[];
    description: string;
    example: string;
}

export const FORMULA_FUNCTIONS: readonly FormulaFunction[] = [
    {
        name: 'if',
        category: 'logic',
        params: [
            { name: '条件', description: '非 0（或 true）视为成立' },
            { name: '真值', description: '条件成立时的结果' },
            { name: '假值', description: '条件不成立时的结果' },
        ],
        description: '条件成立时取真值，否则取假值；只计算被选中的分支。',
        example: 'if(x > 10, x * 2, 0)',
    },
    {
        name: 'min',
        category: 'compare',
        params: [
            { name: 'a', description: '第一个值' },
            { name: 'b', description: '第二个值' },
        ],
        description: '取两个值中的较小值。',
        example: 'min(x, 100)',
    },
    {
        name: 'max',
        category: 'compare',
        params: [
            { name: 'a', description: '第一个值' },
            { name: 'b', description: '第二个值' },
        ],
        description: '取两个值中的较大值。',
        example: 'max(x, 0)',
    },
    {
        name: 'abs',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '绝对值。',
        example: 'abs(x - 50)',
    },
    {
        name: 'sqrt',
        category: 'math',
        params: [{ name: 'a', description: '不小于 0 的数值' }],
        description: '平方根；参数为负数时计算报错。',
        example: 'sqrt(x)',
    },
    {
        name: 'round',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '四舍五入为整数（.5 远离 0 取整）。',
        example: 'round(x / 10)',
    },
];

export const FORMULA_CONSTANTS: readonly { name: string; description: string }[] = [
    { name: 'true', description: '布尔真，参与计算时等于 1' },
    { name: 'false', description: '布尔假，参与计算时等于 0' },
];

export interface FormulaOperator {
    symbol: string;
    /** 二元运算符的结合强度（与后端一致，越大越先算）；一元运算符为 null，始终最先计算。 */
    binding: number | null;
    description: string;
    example: string;
}

/** 按优先级从高到低排列。 */
export const FORMULA_OPERATORS: readonly FormulaOperator[] = [
    { symbol: '!', binding: null, description: '逻辑非：0 得 1，非 0 得 0', example: '!(x > 0)' },
    { symbol: '-', binding: null, description: '取负', example: '-x' },
    { symbol: '+', binding: null, description: '取正（原值）', example: '+x' },
    { symbol: '*', binding: 5, description: '乘', example: 'x * 2' },
    { symbol: '/', binding: 5, description: '除；除数为 0 时计算报错', example: 'x / 10' },
    {
        symbol: '%',
        binding: 5,
        description: '取余（浮点余数）；除数为 0 时报错',
        example: 'x % 60',
    },
    { symbol: '+', binding: 4, description: '加', example: 'x + 1' },
    { symbol: '-', binding: 4, description: '减', example: 'x - 1' },
    { symbol: '<', binding: 3, description: '小于，成立得 1，否则 0', example: 'x < 10' },
    { symbol: '>', binding: 3, description: '大于', example: 'x > 10' },
    { symbol: '<=', binding: 3, description: '小于等于', example: 'x <= 10' },
    { symbol: '>=', binding: 3, description: '大于等于', example: 'x >= 10' },
    { symbol: '==', binding: 2, description: '等于', example: 'x == 1' },
    { symbol: '!=', binding: 2, description: '不等于', example: 'x != 0' },
    {
        symbol: '&&',
        binding: 1,
        description: '逻辑与；左侧为 0 时不计算右侧',
        example: 'x > 0 && x < 10',
    },
    {
        symbol: '||',
        binding: 0,
        description: '逻辑或；左侧非 0 时不计算右侧',
        example: 'x < 0 || x > 10',
    },
];

/** 运算符的优先级序号（1 最高），用于展示。 */
export const formulaOperatorRank = (operator: FormulaOperator) =>
    operator.binding === null ? 1 : 7 - operator.binding;

/** 函数补全与插入使用的 snippet 模板：参数为可 Tab 跳转的占位符，最后一次 Tab 跳到右括号之后。 */
export const formulaFunctionSnippet = (fn: FormulaFunction) =>
    `${fn.name}(${fn.params.map((param) => `\${${param.name}}`).join(', ')})\${}`;

export const formulaFunctionSignature = (fn: FormulaFunction) =>
    `${fn.name}(${fn.params.map((param) => param.name).join(', ')})`;

export const findFormulaFunction = (name: string) =>
    FORMULA_FUNCTIONS.find((fn) => fn.name === name);

export interface FormulaCall {
    fn: FormulaFunction;
    /** 光标所在参数序号（从 0 开始）。 */
    argument: number;
    /** 函数名起始位置。 */
    from: number;
}

/** 光标所在的最内层已知函数调用及当前参数序号，供参数提示使用；不在调用内时返回 null。 */
export function formulaCallAt(text: string, position: number): FormulaCall | null {
    let depth = 0;
    let argument = 0;
    for (let index = position - 1; index >= 0; index -= 1) {
        const character = text[index];
        if (character === ')') depth += 1;
        else if (character === ',' && depth === 0) argument += 1;
        else if (character === '(') {
            if (depth > 0) {
                depth -= 1;
                continue;
            }
            let end = index;
            while (end > 0 && ' \t\r\n'.includes(text[end - 1])) end -= 1;
            let start = end;
            while (start > 0 && /[A-Za-z0-9_]/.test(text[start - 1])) start -= 1;
            const fn = findFormulaFunction(text.slice(start, end));
            if (fn) return { fn, argument, from: start };
            // 普通括号内的逗号不属于外层调用，继续向外查找时重新计数。
            argument = 0;
        }
    }
    return null;
}

export interface FormulaIssue {
    from: number;
    to: number;
    message: string;
}

const FUNCTION_ARITY = new Map<string, number>(
    FORMULA_FUNCTIONS.map((item) => [item.name, item.params.length])
);
const PRECEDENCE: Record<string, number> = Object.fromEntries(
    FORMULA_OPERATORS.flatMap((operator) =>
        operator.binding === null ? [] : [[operator.symbol, operator.binding] as const]
    )
);
/** 双字符运算符在前，与后端按顺序最长匹配一致。 */
const BINARY_OPERATORS = Object.keys(PRECEDENCE).sort((a, b) => b.length - a.length);
const IDENTIFIER = /[A-Za-z_][A-Za-z0-9_]*/y;
/** 与 std::from_chars(double, general) 接受的十进制形式一致。 */
const NUMBER = /(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/y;

class FormulaSyntaxError extends Error {
    constructor(
        message: string,
        readonly from: number,
        readonly to: number
    ) {
        super(message);
    }
}

class FormulaParser {
    private position = 0;
    private nodes = 0;
    readonly variables: { name: string; from: number; to: number }[] = [];

    constructor(private readonly text: string) {}

    parseAll() {
        this.parse(0, 0);
        this.space();
        if (this.position !== this.text.length) {
            const rest = this.text.slice(this.position);
            const single = ['&', '|', '=', '!'].includes(rest[0]);
            this.fail(single ? `不支持的运算符 ${rest[0]}` : '此处需要运算符或结束', 1);
        }
    }

    private fail(message: string, length = 1): never {
        const from = Math.min(this.position, this.text.length);
        throw new FormulaSyntaxError(message, from, Math.min(from + length, this.text.length));
    }

    private space() {
        while (this.position < this.text.length && ' \t\r\n'.includes(this.text[this.position]))
            this.position += 1;
    }

    private take(token: string) {
        this.space();
        if (!this.text.startsWith(token, this.position)) return false;
        this.position += token.length;
        return true;
    }

    private add() {
        if (this.nodes >= 128) this.fail('公式过于复杂（最多 128 个节点）');
        this.nodes += 1;
    }

    private atom(depth: number): void {
        if (depth > 24) this.fail('公式嵌套过深（最多 24 层）');
        if (this.take('(')) {
            this.parse(0, depth + 1);
            if (!this.take(')')) this.fail('缺少右括号 )');
            return;
        }
        for (const op of ['!', '-', '+']) {
            if (this.take(op)) {
                this.atom(depth + 1);
                this.add();
                return;
            }
        }
        this.space();
        const start = this.position;
        IDENTIFIER.lastIndex = start;
        const identifier = IDENTIFIER.exec(this.text);
        if (identifier) {
            const name = identifier[0];
            this.position = start + name.length;
            if (name === 'true' || name === 'false') {
                this.add();
                return;
            }
            if (this.take('(')) {
                let count = 1;
                this.parse(0, depth + 1);
                while (this.take(',')) {
                    if (count === 3) this.fail('函数参数过多');
                    this.parse(0, depth + 1);
                    count += 1;
                }
                if (!this.take(')')) this.fail('缺少右括号 )');
                const arity = FUNCTION_ARITY.get(name);
                if (arity === undefined)
                    throw new FormulaSyntaxError(`未知函数 ${name}`, start, start + name.length);
                if (arity !== count)
                    throw new FormulaSyntaxError(
                        `函数 ${name} 需要 ${arity} 个参数`,
                        start,
                        this.position
                    );
                this.add();
                return;
            }
            this.variables.push({ name, from: start, to: start + name.length });
            this.add();
            return;
        }
        NUMBER.lastIndex = start;
        const number = NUMBER.exec(this.text);
        if (!number || !Number.isFinite(Number(number[0])))
            this.fail(
                this.position >= this.text.length ? '公式不完整' : '此处需要数值、变量、函数或括号'
            );
        this.position = start + number[0].length;
        this.add();
    }

    private parse(minimum: number, depth: number): void {
        this.atom(depth);
        for (;;) {
            this.space();
            const op = BINARY_OPERATORS.find((candidate) =>
                this.text.startsWith(candidate, this.position)
            );
            if (op === undefined || PRECEDENCE[op] < minimum) return;
            this.position += op.length;
            this.parse(PRECEDENCE[op] + 1, depth + 1);
            this.add();
        }
    }
}

/**
 * 定位公式中的第一个错误；variables 为允许引用的变量名。返回 null 表示语法与变量均有效
 * （运行期错误如除零由后端测试接口报告）。
 */
export function findFormulaIssue(text: string, variables: readonly string[]): FormulaIssue | null {
    if (!text.trim()) return { from: 0, to: text.length, message: '请输入公式' };
    if (text.length > FORMULA_MAX_LENGTH)
        return {
            from: FORMULA_MAX_LENGTH,
            to: text.length,
            message: `公式不能超过 ${FORMULA_MAX_LENGTH} 个字符`,
        };
    const parser = new FormulaParser(text);
    try {
        parser.parseAll();
    } catch (error) {
        if (error instanceof FormulaSyntaxError)
            return { from: error.from, to: error.to, message: error.message };
        throw error;
    }
    const unknown = parser.variables.find((variable) => !variables.includes(variable.name));
    if (unknown)
        return {
            from: unknown.from,
            to: unknown.to,
            message: variables.length
                ? `未知变量 ${unknown.name}，可用变量：${variables.join('、')}`
                : `未知变量 ${unknown.name}`,
        };
    return null;
}

/** 公式中引用的变量（去重，按出现顺序）；语法无效时返回 null。 */
export function formulaVariables(text: string): string[] | null {
    const parser = new FormulaParser(text);
    try {
        parser.parseAll();
    } catch (error) {
        if (error instanceof FormulaSyntaxError) return null;
        throw error;
    }
    return [...new Set(parser.variables.map((variable) => variable.name))];
}
