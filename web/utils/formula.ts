/**
 * 公式语法：与后端 service/utils/expression.h 的求值器一致（运算符、优先级、函数与参数个数、
 * 512 字符 / 128 节点 / 24 层嵌套上限）。仅用于编辑器高亮、补全与出错定位；保存时仍以后端校验为准。
 */

export const FORMULA_MAX_LENGTH = 512;

export const FORMULA_FUNCTIONS = [
    { name: 'if', arity: 3, detail: 'if(条件, 真值, 假值)', info: '条件非 0 时取真值，否则取假值' },
    { name: 'min', arity: 2, detail: 'min(a, b)', info: '取较小值' },
    { name: 'max', arity: 2, detail: 'max(a, b)', info: '取较大值' },
    { name: 'abs', arity: 1, detail: 'abs(a)', info: '绝对值' },
    { name: 'sqrt', arity: 1, detail: 'sqrt(a)', info: '平方根（负数报错）' },
    { name: 'round', arity: 1, detail: 'round(a)', info: '四舍五入为整数（.5 远离 0）' },
] as const;

export const FORMULA_CONSTANTS = ['true', 'false'] as const;

/** 双字符运算符在前，与后端按顺序最长匹配一致。 */
export const FORMULA_BINARY_OPERATORS = [
    '||',
    '&&',
    '==',
    '!=',
    '<=',
    '>=',
    '<',
    '>',
    '+',
    '-',
    '*',
    '/',
    '%',
] as const;

export interface FormulaIssue {
    from: number;
    to: number;
    message: string;
}

const FUNCTION_ARITY = new Map<string, number>(
    FORMULA_FUNCTIONS.map((item) => [item.name, item.arity])
);
const PRECEDENCE: Record<string, number> = {
    '||': 0,
    '&&': 1,
    '==': 2,
    '!=': 2,
    '<=': 3,
    '>=': 3,
    '<': 3,
    '>': 3,
    '+': 4,
    '-': 4,
    '*': 5,
    '/': 5,
    '%': 5,
};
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
            const op = FORMULA_BINARY_OPERATORS.find((candidate) =>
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
